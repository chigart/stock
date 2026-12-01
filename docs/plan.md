# Milestone 7 — Batch Processing & Dataset Generation

## Task 1 — Airflow Setup & Configuration
- Introduce Apache Airflow into the local Docker Compose environment.
- Configure Airflow services, metadata database, executor, dependencies, volumes, and environment variables.
- Ensure Airflow can access the project code, local data directory, ClickHouse, and Spark running on the host.
- Configure connections and credentials through environment variables.
- Verify that Airflow can execute Python tasks and submit Spark Batch jobs.
- Keep Airflow isolated from the production deployment.

## Task 2 — Spark Batch Processing Pipeline
- Implement Spark Batch jobs to process historical market data from ClickHouse.
- Reuse existing canonical schemas and data-quality rules where applicable.
- Support filtering by symbols, date ranges, and dataset categories.
- Handle missing values, duplicates, invalid OHLCV records, and inconsistent data.
- Implement transformations required for historical market simulation, including consistent price and volume representation.
- Optimize processing for the available local hardware and avoid unnecessary memory consumption.

## Task 3 — Historical Dataset Generation & Versioning
- Generate clean, game-ready historical datasets from processed market data.
- Define a stable output schema suitable for consumption by the trading game engine.
- Include required metadata: symbols, date ranges, source, processing timestamp, schema version, and dataset version.
- Implement reproducible dataset generation so the same input and configuration produce equivalent outputs.
- Store generated datasets in a structured local directory, using an appropriate format such as Parquet.
- Generate dataset manifests, checksums, and data-quality reports.

## Task 4 — Airflow DAGs & Workflow Orchestration
- Create Airflow DAGs to orchestrate the historical data workflow: source availability checks, ingestion dependencies, Spark processing, validation, dataset generation, and output verification.
- Integrate existing Milestone 6 ingestion functionality rather than reimplementing it.
- Define task dependencies, retries, timeouts, failure handling, and execution logging.
- Support parameterized runs for selected symbols, date ranges, and dataset versions.
- Support manual execution, reruns, and backfills.
- Ensure tasks are idempotent where practical and failed tasks can resume without corrupting existing datasets.

## Task 5 — Production Export, Testing & Documentation
- Implement a reproducible export/import workflow for transferring generated historical datasets from local ClickHouse or Parquet outputs into production ClickHouse.
- Ensure dataset versions and metadata remain traceable after transfer.
- Add unit tests for Spark transformations, dataset generation, and validation.
- Add integration tests for Airflow DAG execution and ClickHouse interactions.
- Perform an end-to-end run from historical source data to a verified game-ready dataset.
- Document Airflow setup, DAGs, Spark jobs, dataset schemas, versioning, execution parameters, and production transfer procedures.
