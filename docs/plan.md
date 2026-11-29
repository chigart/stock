# Milestone 5 — Analytics Storage & Integration

## Objective

Integrate Spark Structured Streaming with ClickHouse to persist processed market data and analytical aggregations.

Implement a reliable, locally runnable analytical storage layer with appropriate schemas, table engines, partitioning, indexing, batch inserts, recovery behavior, and SQL queries.

ClickHouse is the analytical storage system. Kafka remains the streaming transport and replay layer.

## Architecture

```text
Kafka
  │
  ▼
Spark Structured Streaming
  │
  ├── Processed Trades
  ├── Processed Quotes
  ├── Processed Bars
  └── 1-Minute Trade Aggregations
          │
          ▼
    ClickHouse Sink
          │
          ▼
      ClickHouse
          │
          ├── market_trades
          ├── market_quotes
          ├── market_bars
          └── trade_aggregates_1m
```

## Scope

- ClickHouse data modeling
- Table creation and migrations
- Spark-to-ClickHouse integration
- Batch inserts
- Retry handling
- Duplicate handling
- Checkpointing
- Analytical SQL queries
- Integration tests
- Documentation

## Out of Scope

- Airflow
- Historical batch ingestion
- Historical data backfills
- Trading engine
- Frontend
- API
- Prometheus/Grafana
- Cloud deployment
- Kubernetes
- Object storage

---

# Phase 2 — ClickHouse Configuration

### Task 2.1 — Add ClickHouse Client Dependency

Add a Python ClickHouse client dependency.

Prefer:

```text
clickhouse-connect
```

Requirements:

- Pin a compatible version.
- Reuse the existing dependency manager.
- Avoid unnecessary dependencies.
- Do not introduce a separate ClickHouse server or cluster.

### Task 2.2 — Implement ClickHouse Configuration

Extend the existing configuration system.

Example:

```env
CLICKHOUSE_HOST=localhost
CLICKHOUSE_PORT=8123
CLICKHOUSE_DATABASE=market_data
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=
CLICKHOUSE_BATCH_SIZE=10000
CLICKHOUSE_BATCH_TIMEOUT=5
```

Requirements:

- Reuse the existing configuration conventions.
- Support environment variables.
- Validate configuration.
- Update `.env.example`.
- Do not commit credentials.

### Task 2.3 — Implement ClickHouse Client

Implement a reusable ClickHouse client abstraction.

Requirements:

- Connection initialization
- Connection validation
- Query execution
- Batch insertion
- Error handling
- Logging
- Graceful resource cleanup

Do not create a new connection for every individual record.

Keep the implementation compatible with local ClickHouse running in Docker and Spark running locally.

---

# Phase 3 — Database Schema

### Task 3.1 — Create Database Initialization

Implement database initialization.

Database:

```sql
market_data
```

Requirements:

- Initialization must be idempotent.
- Reuse existing database-management conventions.
- Do not delete existing data.
- Do not recreate databases unnecessarily.

### Task 3.2 — Design Trades Table

Create an analytical table for processed trades.

Suggested table:

```text
market_data.market_trades
```

Include relevant fields:

- Event ID
- Symbol
- Event timestamp
- Ingestion timestamp
- Trade price
- Trade size
- Exchange
- Trade conditions
- Source/provider
- Relevant metadata

Requirements:

- Use appropriate ClickHouse data types.
- Use Decimal types for financial values.
- Use UTC timestamps.
- Choose an appropriate table engine.
- Design partitioning and ordering keys for analytical queries.
- Avoid unnecessary columns.
- Document the schema.

### Task 3.3 — Design Quotes Table

Create:

```text
market_data.market_quotes
```

Include:

- Event ID
- Symbol
- Event timestamp
- Ingestion timestamp
- Bid price
- Ask price
- Bid size
- Ask size
- Bid exchange
- Ask exchange
- Relevant conditions
- Source/provider

Requirements:

- Use appropriate data types.
- Preserve financial precision.
- Support time-series queries.
- Design appropriate partitioning and ordering keys.

### Task 3.4 — Design Bars Table

Create:

```text
market_data.market_bars
```

Include:

- Symbol
- Bar timestamp
- Timeframe
- Open
- High
- Low
- Close
- Volume
- VWAP
- Trade count
- Ingestion timestamp

Requirements:

- Financial values must use appropriate Decimal types.
- Volume must use an appropriate numeric type.
- Define timestamp semantics.
- Handle updated bars consistently.
- Design appropriate partitioning and ordering keys.

### Task 3.5 — Design Aggregations Table

Create:

```text
market_data.trade_aggregates_1m
```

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
- Processing timestamp

Requirements:

- Use appropriate data types.
- Define window semantics.
- Design keys for symbol/time-range queries.
- Ensure duplicate aggregation writes can be handled.

### Task 3.6 — Implement Schema Initialization

Implement table initialization using SQL migrations or the existing project convention.

Requirements:

- All tables can be initialized from a clean database.
- Initialization is idempotent.
- Schema changes are versioned or otherwise tracked.
- Existing tables and data are not destroyed.
- Document how schema changes are applied.

---

# Phase 4 — Data Ingestion Integration

### Task 4.1 — Define ClickHouse Sink Architecture

Review the existing Spark streaming application.

Implement the ClickHouse integration using Spark Structured Streaming `foreachBatch` or an equivalent appropriate integration.

Preferred approach:

```text
Kafka
  │
  ▼
Spark Structured Streaming
  │
  ▼
foreachBatch
  │
  ▼
ClickHouse batch insert
```

Requirements:

- Do not introduce a separate Spark cluster.
- Spark continues running locally.
- ClickHouse continues running in Docker.
- Reuse existing Spark transformations.
- Keep ClickHouse-specific code separate from transformation logic.
- Avoid duplicating event processing.

Document the selected approach and its delivery guarantees.

### Task 4.2 — Implement Trades Sink

Persist processed trades into:

```text
market_data.market_trades
```

Requirements:

- Consume the existing processed trade stream.
- Use batch inserts.
- Preserve the existing event schema.
- Map fields explicitly.
- Preserve event timestamps.
- Use appropriate numeric precision.
- Handle empty batches.
- Log batch statistics.

### Task 4.3 — Implement Quotes Sink

Persist processed quotes into:

```text
market_data.market_quotes
```

Requirements:

- Consume the existing processed quote stream.
- Use batch inserts.
- Map fields explicitly.
- Preserve timestamps and market data fields.
- Handle empty batches.
- Log batch statistics.

### Task 4.4 — Implement Bars Sink

Persist processed bars into:

```text
market_data.market_bars
```

Requirements:

- Consume the existing processed bar stream.
- Use batch inserts.
- Handle updated bars according to existing event semantics.
- Map fields explicitly.
- Preserve timeframe and timestamp information.
- Log batch statistics.

### Task 4.5 — Implement Aggregations Sink

Persist one-minute trade aggregations into:

```text
market_data.trade_aggregates_1m
```

Requirements:

- Consume the existing aggregation stream.
- Use batch inserts.
- Preserve window start and end.
- Map fields explicitly.
- Ensure the sink can tolerate retries.
- Log batch statistics.

---

# Phase 5 — Reliability

### Task 5.1 — Implement Batch Insertion

Implement efficient batch insertion.

Requirements:

- Avoid inserting one record at a time.
- Support configurable batch sizes.
- Handle empty batches.
- Avoid loading excessively large batches into driver memory.
- Use appropriate ClickHouse insertion methods.
- Log rows inserted and batch duration.

### Task 5.2 — Implement Retry Handling

Implement retry handling for transient ClickHouse errors.

Requirements:

- Retry transient connection and server errors.
- Use exponential backoff.
- Limit retry attempts.
- Do not retry permanent schema or data errors indefinitely.
- Log failures.
- Allow Spark to retry failed batches when appropriate.

### Task 5.3 — Implement Duplicate Handling

Review Spark checkpoint and `foreachBatch` retry behavior.

ClickHouse inserts are not automatically atomic with Spark checkpoint commits.

Implement a documented duplicate-handling strategy.

Requirements:

- Identify stable event IDs or deterministic keys.
- Handle retried batches.
- Avoid silently assuming exactly-once delivery.
- Use appropriate ClickHouse table engines or deduplication strategies.
- Document any eventual-consistency behavior.
- Ensure analytical queries account for duplicates where necessary.

Do not claim exactly-once delivery unless it is actually guaranteed and tested.

### Task 5.4 — Implement Checkpoint Configuration

Configure separate persistent checkpoints for ClickHouse sink queries.

Requirements:

- Each independent streaming query has its own checkpoint.
- Checkpoints persist across application restarts.
- Checkpoint locations are configurable.
- Restart behavior is documented.
- Checkpoint deletion is not automatic.

### Task 5.5 — Implement Graceful Failure Handling

Ensure:

- ClickHouse connection failures are handled.
- Failed batches are not silently discarded.
- Streaming queries expose failure status.
- Errors are logged.
- Shutdown is graceful.
- Restart recovery is possible.

---

# Phase 6 — Querying and Analytics

### Task 6.1 — Implement Basic Market Queries

Create SQL queries demonstrating:

- Latest trade per symbol
- Latest quote per symbol
- Latest bar per symbol
- Trades within a time range
- Quotes within a time range
- Bars within a time range

Use appropriate ClickHouse query patterns.

### Task 6.2 — Implement Aggregation Queries

Create queries demonstrating:

- One-minute trade statistics
- VWAP over a time range
- Volume by symbol
- Trade count by symbol
- Highest-volume symbols
- Price range over a time period

### Task 6.3 — Implement Query Examples

Create:

```text
docs/analytics/queries/
```

Add SQL files containing reusable analytical queries.

Requirements:

- Queries must be runnable against the implemented schema.
- Avoid unnecessary complexity.
- Document query purpose.
- Account for duplicate-handling strategy.

### Task 6.4 — Validate Query Performance

Evaluate representative queries.

Review:

- Partition pruning
- Sorting keys
- Filtering by symbol
- Filtering by timestamp
- Aggregation performance

Do not introduce premature optimization.

Document any necessary schema adjustments.

---

# Phase 7 — Application Integration

### Task 7.1 — Integrate ClickHouse Sink Into Streaming Application

Integrate ClickHouse sinks into the existing Spark streaming application.

Requirements:

- Reuse existing configuration.
- Reuse existing event schemas.
- Do not duplicate transformations.
- Use independent streaming queries where appropriate.
- Configure separate checkpoint locations.
- Ensure failure handling is consistent.

### Task 7.2 — Implement CLI Integration

Extend the existing CLI.

Example:

```bash
uv run python -m stock_market_platform stream start
```

The application should support starting the complete streaming pipeline, including Kafka processing and ClickHouse persistence.

If useful, provide commands to initialize the ClickHouse database:

```bash
uv run python -m stock_market_platform storage init
```

Follow the existing CLI conventions.

### Task 7.3 — Add Operational Commands

Provide appropriate commands or Makefile targets for:

- Initializing ClickHouse schema
- Starting infrastructure
- Starting stream processing
- Running integration tests
- Querying ClickHouse
- Viewing application logs

Do not duplicate existing operational scripts.

---

# Phase 8 — Testing

### Task 8.1 — Unit Tests

Implement tests for:

- ClickHouse configuration
- Event-to-table mapping
- Data type conversion
- Timestamp conversion
- Batch formatting
- Retry behavior
- Schema initialization logic

Use mocks where appropriate.

### Task 8.2 — ClickHouse Integration Tests

Use the existing local ClickHouse instance.

Test:

- Database initialization
- Table initialization
- Inserting trades
- Inserting quotes
- Inserting bars
- Inserting aggregations
- Querying inserted data
- Data type correctness

Do not require external market data credentials.

### Task 8.3 — Spark Integration Tests

Test the Spark-to-ClickHouse pipeline.

Verify:

1. Produce events to Kafka.
2. Start Spark streaming.
3. Process events.
4. Insert into ClickHouse.
5. Query ClickHouse.
6. Verify expected values.

Test all four data categories.

### Task 8.4 — Failure and Recovery Tests

Test:

- ClickHouse temporarily unavailable
- Failed insert
- Spark restart
- Checkpoint recovery
- Batch retry
- Duplicate batch
- Malformed input
- Schema mismatch

Ensure failures are visible and data is not silently discarded.

### Task 8.5 — End-to-End Test

Perform a complete local integration test:

```text
Synthetic Event Generator
        │
        ▼
Kafka
        │
        ▼
Spark Structured Streaming
        │
        ├── Validation
        ├── Deduplication
        └── Aggregation
        │
        ▼
ClickHouse
        │
        ▼
SQL Queries
```

Verify that generated data is correctly persisted and queryable.

---

# Phase 9 — Documentation

### Task 9.1 — Document ClickHouse Architecture

Create:

```text
docs/storage/
    architecture.md
    schema.md
    operations.md
    reliability.md
```

Document:

- ClickHouse role
- Database structure
- Tables
- Data types
- Partitioning
- Sorting keys
- Ingestion architecture
- Batch inserts
- Retry handling
- Duplicate handling
- Checkpoints
- Recovery
- Limitations

### Task 9.2 — Document Analytical Queries

Document how to run the example SQL queries.

Include examples for:

- Trades
- Quotes
- Bars
- Aggregations

### Task 9.3 — Update README

Update the project README with:

- Analytics storage overview
- ClickHouse setup
- Schema initialization
- Starting the streaming pipeline
- Querying data
- Running tests
- Troubleshooting

Keep it concise.

### Task 9.4 — Update Architecture Diagram

Update the project architecture:

```text
Market Data Provider
        │
        ▼
Python Ingestion
        │
        ▼
Kafka
        │
        ▼
Spark Structured Streaming
        │
        ├── Validation
        ├── Deduplication
        ├── Event-time processing
        └── Aggregations
        │
        ├──────────────► Kafka Processed Topics
        │
        ▼
ClickHouse
        │
        ├── Trades
        ├── Quotes
        ├── Bars
        └── Aggregations
```

---

# Phase 10 — Final Verification

### Task 10.1 — Run Full Test Suite

Run all project tests.

Fix regressions introduced by Milestone 5.

Do not modify unrelated functionality.

### Task 10.2 — Verify Clean Initialization

Verify that the system can initialize ClickHouse from a clean database.

Requirements:

- Database creation succeeds.
- All tables are created.
- Initialization is repeatable.
- No existing data is accidentally deleted.

### Task 10.3 — Verify End-to-End Pipeline

Verify:

- Kafka is running.
- Spark is running locally.
- ClickHouse is running.
- Events are processed.
- Data is persisted.
- Analytical queries return expected results.

### Task 10.4 — Verify Recovery

Perform the following:

1. Start infrastructure.
2. Initialize ClickHouse.
3. Start streaming.
4. Produce test events.
5. Verify persisted data.
6. Stop Spark.
7. Restart Spark using existing checkpoints.
8. Produce additional events.
9. Verify processing resumes.
10. Verify duplicate behavior.

### Task 10.5 — Final Review

Verify:

- All tests pass.
- ClickHouse schemas are documented.
- Data is queryable.
- Streaming integration works.
- Checkpoints persist.
- Retry behavior works.
- Duplicate behavior is documented.
- No credentials are committed.
- No future milestone functionality was introduced.

Provide a final summary containing:

- Implemented functionality
- Files changed
- Tests executed
- Test results
- Known limitations
- Manual steps required

---

# Definition of Done

- [ ] ClickHouse client integrated.
- [ ] Database initialization implemented.
- [ ] Trades table implemented.
- [ ] Quotes table implemented.
- [ ] Bars table implemented.
- [ ] One-minute aggregations table implemented.
- [ ] Schema initialization is idempotent.
- [ ] Spark streaming writes to ClickHouse.
- [ ] Batch inserts implemented.
- [ ] Retry handling implemented.
- [ ] Duplicate handling strategy implemented and documented.
- [ ] Persistent checkpoints configured.
- [ ] Analytical SQL queries implemented.
- [ ] Integration tests pass.
- [ ] End-to-end test passes.
- [ ] Recovery test passes.
- [ ] Documentation complete.

---

# Instructions for GitHub Copilot Agent

1. Execute only one task at a time.
2. Inspect the existing implementation before making changes.
3. Follow existing architecture and coding conventions.
4. Reuse existing functionality.
5. Do not duplicate Kafka or Spark processing logic.
6. Do not implement future milestones.
7. Do not modify unrelated files.
8. Do not introduce unnecessary dependencies.
9. Keep the implementation suitable for local development.
10. Add tests for new functionality.
11. Run relevant tests after each task.
12. Update this plan by marking completed tasks.
13. Report changed files, implementation details, tests, and issues after each task.
14. Stop after the requested task and wait for further instructions.

Start with **Task 1.1 — Review Existing Architecture**.

Do not implement anything until the review is complete.