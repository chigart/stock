# Milestone 7 — Batch Processing & DWH Implementation

## Task 1 — Airflow Setup & Spark Batch Integration
- Introduce Apache Airflow into the local Docker Compose environment.
- Configure Airflow services, metadata database, executor, dependencies, volumes, and environment variables.
- Ensure Airflow can access project code, the local data lake, ClickHouse, and Spark running on the host.
- Configure connections and credentials securely through environment variables.
- Implement a reliable mechanism for Airflow to submit and monitor Spark Batch jobs.
- Verify task execution, logging, retries, and communication between services.
- Keep Airflow and its dependencies out of the production application deployment.

## Task 2 — Bronze-to-Silver Spark Batch Pipeline
- Implement Spark Batch jobs to transform Bronze Parquet data into the Silver layer.
- Apply canonical schemas and data normalization.
- Implement data-quality checks for OHLCV relationships, volume, missing values, invalid records, and duplicates.
- Normalize instrument identifiers, dates, timestamps, and numeric precision.
- Handle inconsistent source records and maintain source lineage.
- Support processing by symbols, date ranges, and dataset subsets.
- Implement efficient partitioning, file sizing, and memory usage for the available hardware.
- Make transformations reproducible and safe to rerun.

## Task 3 — Dimensional Data Warehouse Implementation
- Implement the ClickHouse DWH using the dimensional modeling design established for the project.
- Create and populate appropriate fact and dimension tables.
- Define fact table grain, business keys, surrogate keys where useful, relationships, and historical attribute handling.
- Implement historical market data fact tables and relevant dimensions, such as instruments, dates, and exchanges where supported by source data.
- Define appropriate ClickHouse engines, partitioning, ordering keys, and data types for analytical workloads.
- Load Silver data into the DWH using reliable, incremental-capable batch processing.
- Ensure idempotency, data consistency, and traceability back to Bronze sources.
- Add analytical SQL queries to validate the dimensional model and demonstrate typical warehouse workloads.

## Task 4 — Gold Data Products & Game Dataset Generation
- Implement Gold data products using the dimensional DWH as the analytical foundation.
- Create useful analytical marts, including daily market performance, instrument performance, trading volume, and historical price metrics.
- Define consistent metric calculations, aggregation grain, and business rules.
- Generate curated historical datasets for the trading game using validated Gold data.
- Define a stable, documented dataset schema suitable for consumption by the game engine.
- Support configurable symbols, date ranges, and dataset selections.
- Export game-ready datasets in Parquet with manifests, schema versions, metadata, and checksums.
- Ensure generated datasets are reproducible and independent of the application database.

## Task 5 — Airflow DAGs, Testing & End-to-End Validation
- Implement Airflow DAGs orchestrating the complete Bronze-to-Silver-to-DWH-to-Gold workflow.
- Define task dependencies, scheduling, retries, timeouts, failure handling, and execution logging.
- Support parameterized runs, manual execution, reruns, and backfills.
- Ensure failed tasks can be retried without corrupting existing data or creating duplicates.
- Integrate existing ingestion functionality where source acquisition needs to be part of an orchestrated workflow.
- Add unit tests for Spark transformations, data quality, dimensional models, and Gold generation.
- Add integration tests for ClickHouse loading and Airflow DAG execution.
- Validate the complete workflow using the available historical dataset.
- Document DAGs, transformations, DWH schemas, dimensional models, Gold data products, and dataset generation procedures.
- Implement a reproducible procedure for exporting generated datasets and importing them into production ClickHouse.
