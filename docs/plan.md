# Milestone 5 — Analytics Storage & Integration

## Objective

Integrate the existing Spark Structured Streaming pipeline with local ClickHouse to persist processed market data and analytical aggregations.

Implement an analytical storage layer that supports efficient querying, reliable ingestion, duplicate handling, and local development.

ClickHouse is used exclusively for local analytics and data processing in this milestone. Production deployment and historical dataset exports are out of scope.

## Task 1 — ClickHouse Schema & Client

Implement ClickHouse integration infrastructure.

Requirements:

- Add a suitable Python ClickHouse client dependency.
- Extend the existing configuration system.
- Implement a reusable ClickHouse client.
- Implement database initialization.
- Create tables for:
  - Processed trades
  - Processed quotes
  - Processed bars
  - One-minute trade aggregations
- Use appropriate ClickHouse table engines.
- Design partitioning and ordering keys for time-series analytical queries.
- Use appropriate data types, including Decimal for financial values.
- Use UTC timestamps with clearly defined semantics.
- Implement idempotent schema initialization.
- Provide a mechanism for managing schema changes without destroying existing data.
- Update `.env.example`.

Database:

```text
market_data
```

Tables:

```text
market_data.market_trades
market_data.market_quotes
market_data.market_bars
market_data.trade_aggregates_1m
```

Inspect the existing event schemas and Spark output schemas before designing tables. Avoid unnecessary columns and duplicated data.

---

## Task 2 — Spark-to-ClickHouse Integration

Integrate ClickHouse persistence into the existing Spark Structured Streaming application.

Requirements:

- Use Spark Structured Streaming `foreachBatch` or an appropriate equivalent.
- Consume existing processed Kafka streams.
- Persist trades, quotes, bars and one-minute aggregations into their corresponding ClickHouse tables.
- Keep ClickHouse-specific sink logic separate from streaming transformations.
- Reuse existing Spark configuration and event schemas.
- Implement explicit field mapping.
- Use batch inserts rather than individual record inserts.
- Support configurable batch sizes.
- Handle empty batches.
- Avoid excessive memory usage.
- Preserve event timestamps and financial precision.
- Use separate checkpoint locations for independent streaming queries.
- Ensure Spark continues running locally outside Docker Compose.
- ClickHouse remains containerized.

The resulting architecture:

```text
Kafka
  │
  ▼
Spark Structured Streaming
  │
  ├── Processed Trades
  ├── Processed Quotes
  ├── Processed Bars
  └── Trade Aggregations
          │
          ▼
     ClickHouse Sink
          │
          ▼
      Local ClickHouse
```

Do not duplicate existing Spark processing logic or introduce another ingestion service.

---

## Task 3 — Reliability & Data Consistency

Implement reliability mechanisms for ClickHouse ingestion.

Requirements:

- Retry transient ClickHouse connection and insertion errors.
- Use bounded retries and exponential backoff.
- Distinguish transient failures from permanent data/schema errors.
- Ensure failed batches are not silently discarded.
- Integrate sink failures with Spark streaming failure handling.
- Implement and document duplicate-handling behavior.
- Account for Spark `foreachBatch` retries and checkpoint recovery.
- Use stable event identifiers or deterministic keys where available.
- Evaluate suitable ClickHouse table engines and deduplication strategies.
- Ensure analytical queries can account for potential duplicates.
- Document actual delivery guarantees.
- Do not claim exactly-once delivery without proving it.
- Support graceful shutdown and restart recovery.
- Ensure checkpoint persistence.

Review the interaction between Spark checkpoints and ClickHouse inserts. They are not an atomic transaction, so the implementation must explicitly account for batch retries and potential duplicate writes.

---

## Task 4 — Analytical Queries & Testing

Implement reusable analytical SQL queries and comprehensive integration tests.

### Analytical queries

Create SQL examples for:

- Latest trade per symbol.
- Latest quote per symbol.
- Latest bar per symbol.
- Trades within a specified time range.
- Price and volume statistics by symbol.
- One-minute VWAP.
- Trade counts by symbol.
- Highest-volume symbols.
- Price range over a specified period.

Store query examples in:

```text
docs/analytics/queries/
```

### Testing

Implement:

- Unit tests for configuration, event mapping, type conversion and batch formatting.
- Tests for retry and failure handling.
- ClickHouse integration tests for database and table initialization.
- Insert and query tests for all four datasets.
- Spark-to-ClickHouse integration tests using local Kafka and ClickHouse.
- Duplicate batch tests.
- Checkpoint recovery tests.
- Failure tests for unavailable ClickHouse and insertion errors.

Use synthetic data and deterministic test fixtures. No external market data API credentials should be required.

Verify the correctness of financial calculations and stored data types.

---

## Task 5 — CLI, Documentation & End-to-End Validation

Integrate the functionality into the existing application and operational workflow.

Requirements:

- Extend the existing CLI to support ClickHouse initialization where appropriate.
- Ensure the existing streaming command can run the complete pipeline, including ClickHouse persistence.
- Avoid duplicating existing CLI commands or scripts.
- Provide convenient Makefile targets where appropriate.
- Document ClickHouse architecture, schemas, table engines, partitioning, ordering keys, ingestion, retry behavior, duplicate handling and checkpoints.
- Update the main README with setup, initialization, running the pipeline, querying data and troubleshooting.
- Update the architecture diagram.

Perform an end-to-end validation:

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
        ├── Event-Time Processing
        └── Aggregation
        │
        ▼
ClickHouse
        │
        ▼
Analytical SQL Queries
```

Verify:

1. Infrastructure starts successfully.
2. ClickHouse schema initializes correctly.
3. Streaming application starts.
4. Synthetic events are produced.
5. Events are processed and persisted.
6. All four tables contain expected records.
7. Analytical queries return correct results.
8. Spark can restart using existing checkpoints.
9. Failure and duplicate handling behave as documented.
10. The full test suite passes.

Report implemented functionality, files changed, tests executed, results and known limitations.

---

Start with **Task 1 — ClickHouse Schema & Client**. Inspect the existing architecture and implement only this task before proceeding to the next.