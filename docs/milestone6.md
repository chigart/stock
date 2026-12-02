# Milestone 6 — Medallion Architecture & DWH Correction

## Task 0
- Raw data structure changed. It now has nasdaq and nyse data, has dont overlap and has no duplicates. And /delisted folder, that has delisted tickers data. That data needs to be ingested to the same format as nasdaq/nyse.

## Task 1 — Establish Medallion Data Lake Structure
- Introduce explicit Raw, Bronze, Silver, and Gold data layers.
- Organize local filesystem storage under a configurable data lake root directory.
- Keep original Paul Mooney Kaggle archives and extracted CSV files immutable in Raw.
- Use Parquet as the storage format for Bronze and subsequent lake layers.
- Define consistent directory naming, dataset organization, and partitioning conventions.
- Keep all large datasets and generated files outside Git.

## Task 2 — Implement Bronze Layer
- Adapt the existing historical ingestion pipeline to create Bronze Parquet data from the original CSV files.
- Preserve source-level records and avoid applying business transformations.
- Include ingestion metadata and source lineage: source dataset, original filename, symbol, ingestion timestamp, and dataset version.
- Support configurable batch processing without loading the entire dataset into memory.
- Implement idempotent ingestion, safe reruns, and recovery from interrupted processing.
- Generate manifests containing schemas, record counts, source files, and ingestion status.

## Task 3 — Establish Silver Layer & Historical DWH Modeling
- Create a Silver layer containing cleaned, validated, normalized, and conformed historical market data.
- Define canonical schemas for instruments and historical OHLCV market data.
- Design ClickHouse as the analytical Data Warehouse, with clearly separated logical schemas or databases for staging, core analytical models, and marts.
- Introduce dimensional modeling conventions, including fact tables and dimension tables where appropriate.
- Define suitable grain, primary business keys, surrogate keys where useful, relationships, and historical attribute handling.
- Account for ticker changes, instrument identity, duplicate records, missing values, and source inconsistencies.
- Preserve lineage from Silver records to Bronze source data.
- Keep the physical Silver Parquet layer and ClickHouse analytical models logically consistent.

## Task 4 — Establish Gold Layer & Analytical Data Products
- Define Gold as the layer for business-ready analytical data products.
- Design initial market analytics marts using dimensional modeling principles.
- Include appropriate examples such as daily market performance, instrument performance, and trading-volume analytics.
- Define fact and dimension relationships, aggregation grain, and metric calculation rules.
- Store suitable Gold outputs in ClickHouse for analytical querying and in Parquet where portable datasets are required.
- Ensure Gold models can support future historical trading simulation without coupling them to application-specific database structures.

## Task 5 — Integrate Existing Implementation & Validate Architecture
- Refactor existing historical ingestion and storage code to follow the new layer responsibilities.
- Preserve existing working functionality wherever it fits the architecture.
- Ensure historical data is not loaded directly into final analytical models without passing through the defined transformations.
- Keep the existing live Kafka, Spark Streaming, and ClickHouse pipeline operational.
- Standardize configuration, schemas, metadata, and naming conventions across the layers.
- Add tests for layer transitions, schema consistency, lineage, idempotency, dimensional relationships, and data quality.
- Update architecture documentation, data flow diagrams, data dictionary, and storage documentation.
- Validate the complete Raw → Bronze → Silver → Gold flow using the available historical dataset.
