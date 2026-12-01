# Milestone 6 — Historical Dataset Ingestion

## Task 1 — Dataset Acquisition & Source Management
- Use the Paul Mooney Stock Market Data Kaggle dataset as the sole source of historical market data. Data will be kept in /data/raw. For now it has real folder structure and only a few files, full dataset will be downloaded by user later.
- Document the dataset structure, source, license, and known limitations.

## Task 2 — Raw Storage & Dataset Discovery
- Preserve original dataset files in a local raw-data directory without modifying source data.
- Implement dataset discovery to identify available files, symbols, categories/exchanges, file sizes, schemas, and date ranges.
- Generate a dataset inventory and ingestion manifest.
- Handle the dataset's different directory structures and data categories.
- Support selectively processing dataset subsets without requiring the entire dataset to be loaded into memory.

## Task 3 — Data Validation, Normalization & Quality Analysis
- Implement parsing and normalization of source files into the project's canonical historical market-data schema.
- Validate dates, OHLC relationships, volume, data types, missing values, malformed records, and duplicate records.
- Identify inconsistencies between files and dataset categories.
- Normalize timestamps, symbols, numeric precision, and column naming.
- Produce data-quality statistics and reports, including symbol-level coverage and date ranges.
- Preserve source lineage so normalized records can be traced back to their original files.

## Task 4 — Bulk ClickHouse Ingestion
- Implement scalable bulk ingestion of normalized historical data into ClickHouse.
- Use the existing ClickHouse infrastructure and client integration.
- Create dedicated historical tables, keeping historical datasets logically separated from live market data.
- Support configurable batch sizes and avoid loading the entire dataset into memory.
- Implement idempotent ingestion, checkpoints, retries, and recovery from interrupted processing.
- Support ingestion of the full dataset or selected subsets.
- Ensure ingestion can be repeated without creating unintended duplicate records.

## Task 5 — CLI, Testing, Documentation & End-to-End Validation
- Provide CLI commands for dataset discovery, validation, ingestion, status reporting, and quality reports.
- Implement unit tests for parsing, normalization, validation, and ingestion logic.
- Add integration tests for ClickHouse ingestion and duplicate handling.
- Validate the complete workflow using a representative dataset sample before running full ingestion.
- Document setup, dataset acquisition, directory structure, commands, schema, quality metrics, ingestion behavior, and known dataset limitations.
- Perform and document a full end-to-end ingestion run.

Start with Task 1 — Dataset Acquisition & Source Management. Implement only this task before proceeding.