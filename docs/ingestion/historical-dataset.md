# Historical stock-market dataset

## Source, acquisition, and license

Paul Mooney's [Stock Market Data (NASDAQ, NYSE, S&P500) dataset on
Kaggle](https://www.kaggle.com/datasets/paultimothymooney/stock-market-data)
is described as daily market data. Its listing identifies the license as
**“Other (specified in description)”** and does not provide accessible terms.
Kaggle availability is not a license to redistribute the files: review the
dataset description and applicable provider/exchange terms before reuse.

The local delisted files come from Arandkei's Historical Delisted Assets
Archive, whose included README specifies CC BY 4.0. Preserve the required
attribution and review the source terms before reuse.

Keep original archives and extracted source files unchanged under the ignored
local `data/raw/` directory. The supplied layout is:

```text
data/raw/
└── archive/
    ├── nasdaq/<symbol>.csv
    ├── nyse/<symbol>.csv
    └── delisted/<ticker>_<start>_<end>_ARANDKEI.csv
```

Discovery scans nested category folders and records paths relative to the
selected Raw root. NASDAQ/NYSE symbols come from filenames; delisted symbols
come from row-level `TICKER` values. Do not commit source or generated data.

## Source format and canonical representation

NASDAQ and NYSE CSVs use `Date`, `Low`, `Open`, `Volume`, `High`, `Close`, and
`Adjusted Close`. Delisted CSVs include `TICKER`, `DATE`, OHLCV, `ADJ_CLOSE`,
and additional precomputed indicators. Bronze preserves all source column
names and textual values; Silver uses only canonical daily-bar fields.
Supported date formats are `DD-MM-YYYY`, `YYYY-MM-DD`, and compact `YYYYMMDD`.
Dates remain session dates, not UTC timestamps.

Each canonical bar retains its symbol, category, relative source file, and
source row. Invalid rows remain traceable in Bronze and are reported by Silver.
Duplicate dates within a source file are reported and Silver retains the first
row. Different source categories remain distinct. The sources do not provide
a cross-reference for ticker changes, so each source/category/symbol is treated
as its own instrument identity.

The discovery and quality API is in `stock_market_platform.historical`:

```python
from pathlib import Path

from stock_market_platform.historical import (
    analyze_dataset,
    build_ingestion_manifest,
    discover_dataset,
    iter_normalized_records,
    write_json_report,
)

inventory = discover_dataset()  # defaults to <project>/data/raw
manifest = build_ingestion_manifest(inventory)
quality = analyze_dataset(inventory)
write_json_report(manifest, Path("data/reports/manifest.json"))
write_json_report(quality, Path("data/reports/quality-report.json"))

for result in iter_normalized_records(inventory):
    if result.bar is not None:
        print(result.bar.model_dump(mode="json"))
    else:
        print(result.source_file, result.source_row, result.issues)
```

`discover_dataset` accepts `categories`, `symbols`, and root-relative `files`
filters. Inventory and normalization iterate over records without loading the
full dataset into memory. Invalid rows and file schema issues remain visible.

## Medallion storage and warehouse

`DATA_LAKE_ROOT` (default `<project>/data`) or `--lake-root` selects the local
lake root. Raw remains at `data/raw` by default and is never rewritten or
copied. Generated data is ignored by Git.

| Layer | Default location | Contents |
|---|---|---|
| Raw | `data/raw/` | Immutable source archives and extracted CSVs |
| Bronze | `data/bronze/` | One source CSV row per Parquet row, with exact source header/value arrays |
| Silver | `data/silver/` | Valid canonical OHLCV rows with source lineage and instrument keys |
| Gold | `data/gold/` | Versioned analytical and game-ready Parquet products with manifest/checksums |
| Core | ClickHouse | Conformed instrument/date dimensions and daily-bar fact |
| Marts | ClickHouse | Daily market performance, instrument performance, and daily trading volume |

Bronze files are partitioned by source category and symbol. Rows include source
dataset, relative filename, symbol, category, source row, UTC ingestion time,
dataset version, and original source fields. SHA-256 source fingerprints,
schema versions, row counts, source files, and ingestion status are recorded
in atomic manifests. Parquet writes use bounded batches and temporary files
that are atomically finalized. Re-running an unchanged file, schema, and
sample selection skips completed output.
The Airflow Bronze stage distributes independent CSV files across Spark tasks;
each task streams its input and writes bounded PyArrow batches. The standalone
`historical bronze` CLI continues to use the single-process ingestor.

Spark Silver validates required fields, numeric values, positive prices,
nonnegative whole-share volume, OHLC relationships, and row widths. Invalid
records are excluded from Silver and counted by issue code in its manifest.
Spark processes up to 100 Bronze files with the same source header per batch,
sharing the Spark aggregation and Parquet write while preserving per-file
quality counts, replay checkpoints, and Silver output paths.
Silver preserves source numeric values as strings so Spark's floating-point
evaluation does not alter source precision. The ClickHouse loader parses
these values as decimal; Core prices and adjusted close use `Decimal(76,38)`
and volume uses `Decimal(38,0)`.
Instrument keys are stable hashes of source dataset, category, and symbol.
The exchange dimension is known only for the NASDAQ/NYSE source categories;
delisted records are not assigned an inferred exchange.
ClickHouse facts and daily marts are partitioned by year to keep local insert
batches within ClickHouse's partition and part-count limits.
Mart refresh discovers years without `FINAL`, then applies `FINAL` within each
year when aggregating daily and instrument metrics. Instrument summaries are
combined across years, avoiding a full-table `FINAL` scan.

The active ClickHouse data model uses Core and Marts. The Silver loader writes
directly to Core without a staging-bar copy. Replay checkpoints are operational
metadata, not a staging data layer:

| Namespace | Tables | Purpose |
|---|---|---|
| `core_` | `core_dim_instrument`, `core_dim_date`, `core_fact_daily_bars_yearly` | Conformed instrument/date dimensions and daily-bar fact |
| `mart_` | `mart_daily_market_performance_yearly`, `mart_instrument_performance`, `mart_daily_trading_volume_yearly` | Query-ready analytics |
| Operational | `staging_historical_load_checkpoints` | Per-file Silver replay state; legacy table name |

Yearly partitioned tables are active targets; the original monthly Core and
Mart tables are preserved during schema upgrades. Legacy
`staging_historical_bars` tables may still exist from earlier migrations, but
the current loader neither reads nor writes them. The restricted application
account lacks `DROP TABLE`, so removing those old tables requires separate
administrator cleanup.
The fact grain is one source record for a source-qualified instrument and
session date. Source file and row are part of the traceable replay identity.
The instrument dimension has a stable key, source/category/symbol attributes,
observed date bounds, and source-file lineage. The date dimension uses
`YYYYMMDD` keys. No ticker-change identity is inferred. ClickHouse
`ReplacingMergeTree` tables and per-file checkpoints make replays logically
idempotent; use `FINAL` when a query needs immediate replacement of replayed
rows.

Mart metric rules:

- **Daily market performance:** one row per source/category/session date;
  advances, declines, unchanged instruments, average same-session
  close-versus-open return, share volume, and close-times-volume dollar volume.
- **Instrument performance:** one row per source-qualified instrument;
  observed first/last dates, first open, last close, period return, trading
  days, total volume, highest high, and lowest low.
- **Daily trading volume:** one row per source-qualified instrument/session;
  reported share volume and close-times-volume dollar volume.

These are descriptive source-derived metrics, not adjusted total returns or
investment recommendations. The source's adjusted-close methodology and
point-in-time universe are not independently verified.

## Gold exports

`historical gold` exports one or more products from the ClickHouse warehouse
to `data/gold/` (or the selected `DATA_LAKE_ROOT`). Parquet schemas are version
`1.0`; the versioned paths, stable column order/types, source table, row count,
selection filters, metric semantics, and SHA-256 checksums are recorded in
`data/gold/manifest.json`. Writes use ClickHouse row-block streaming and
temporary files so the full result is not loaded into Python memory and
incomplete files are not published.
Gold manifests and Parquet exports are created with read permissions for
separate read-only consumers such as the API container.

| Dataset | Source | Grain and contents |
|---|---|---|
| `daily_market_performance` | `mart_daily_market_performance_yearly` | Source/category/session, instrument and advance/decline counts, average intraday return, total volume, dollar volume |
| `instrument_performance` | `mart_instrument_performance` | Source-qualified instrument, observed period, first/last prices, full-period return, trading days, volume, highest/lowest price |
| `daily_trading_volume` | `mart_daily_trading_volume_yearly` | Source-qualified instrument/session, share volume, dollar volume |
| `game_daily_bars` | `core_fact_daily_bars_yearly` | Session, stable instrument key, source/category/symbol, OHLC, adjusted close, volume |

Game bars are ordered by source-qualified instrument and session and retain
source identity; they do not infer ticker changes, corporate actions, or a
point-in-time universe. `adjusted_close` is nullable. Monetary fields retain
the ClickHouse decimal precision, while volume is a whole-number decimal.
Gold exports from yearly-partitioned ClickHouse tables apply `FINAL` within
each partition with one query thread, a bounded block size, and one `FINAL`
worker. This preserves replay deduplication because each table's sorting key
includes the trade date, while avoiding cross-partition merges and limiting
query memory on constrained ClickHouse instances.
Daily trading volume and game bars are queried in ascending batches of 64
instrument keys. The batches follow their leading ClickHouse sort key, keeping
the final Parquet row order stable while bounding the data reconciled per query.
`start_date` and `end_date` are inclusive for daily datasets. Instrument
performance metrics are full-period mart values; those dates select
instruments whose observed first/last range overlaps the requested interval.
The daily market mart is already aggregated by source/category/date and cannot
apply a symbol filter. When symbols are requested, the manifest records that
the daily-market product did not apply that filter.

Exporting `game_daily_bars` also generates a versioned, checksummed
`game_catalog/v1/` JSON artifact and records it in the Gold manifest. The
catalog is derived from the exact exported Parquet file and contains dataset
coverage, instrument metadata, and the top 100 volume-ranked instruments for
each built-in game era. The API uses it for quick-start options and lightweight
lobby summaries instead of scanning the full bars file or replaying each saved
session. Existing Gold releases need a `historical gold` export with
`--datasets game_daily_bars` to generate the catalog; quick-start endpoints return
a clear dataset error when its matching catalog is missing or invalid.

### Historical trading simulator

The standalone `stock_market_platform.simulator` package consumes a Gold
`game_daily_bars` export and does not connect to ClickHouse. Inspect an export
to discover stable, source-qualified instrument keys and their observed
coverage:

```bash
python -m stock_market_platform simulator inspect --gold-dir data/gold
```

Run a simulation with selected keys, inclusive dates, and optional order
arguments:

```bash
python -m stock_market_platform simulator run \
  --gold-dir data/gold \
  --instrument-keys replace-with-instrument-key \
  --start-date 2010-01-01 --end-date 2020-12-31 \
  --starting-cash 100000 --transaction-fee 1 --slippage-bps 5 \
  --order replace-with-instrument-key,buy,market,10
```

Both commands verify the manifest version, Gold schema version, Parquet
schema, row count, and SHA-256 before use. If the manifest contains multiple
game-bar exports, specify the Gold-relative Parquet path with
`--dataset-path`. The loader requires each selected key to exist and have bars
in the requested range, and rejects duplicate instrument/session bars.
Dates where another selected instrument has data but a key has no bar are
reported during replay.

The session calendar is the sorted union of observed dates in the selected
export; it does not infer exchange holidays or sessions absent from all
selected instruments. Orders may be submitted before the first session or
after a completed session, and are eligible no earlier than the next observed
session. Market orders use that session's open. Limit orders fill at a
favorable opening gap or at the limit when the completed daily range reaches
it. Since daily bars cannot establish intraday ordering or liquidity, fills
are deterministic and all-or-none; unfilled limits remain pending until
cancelled or simulation end. Portfolio valuation uses each session's close
and carries forward the last available close for a held instrument with a
missing bar.

Raw OHLCV drives execution and valuation. Adjusted close is retained in Gold
but is not used to infer split or dividend events; corporate actions,
point-in-time universe completeness, and survivorship bias are not modeled.
The CLI emits a JSON report, and simulation state is in-memory rather than
persisted. See [Milestone 9](../milestone9.md) for the delivered engine scope.

Export all products, or choose products and filters:

```bash
python -m stock_market_platform historical gold \
  --lake-root data --datasets game_daily_bars daily_trading_volume \
  --symbols AAPL MSFT --start-date 2010-01-01 --end-date 2020-12-31
```

The Airflow `historical_batch_pipeline` DAG exports all Gold products by
default. To limit products in a complete run, set the `gold_datasets` DAG
parameter.

### Portable ClickHouse handoff

Gold generation is local and does not connect to or deploy into a remote
database. Before transferring a selected Parquet file, verify it against the
manifest:

```bash
python - <<'PY'
import hashlib
import json
from pathlib import Path

root = Path("data/gold")
manifest = json.loads((root / "manifest.json").read_text())
for dataset in manifest["datasets"]:
    path = root / dataset["relative_path"]
    digest = hashlib.file_digest(path.open("rb"), "sha256").hexdigest()
    if digest != dataset["sha256"]:
        raise SystemExit(f"Checksum mismatch: {path}")
print("Gold Parquet checksums verified")
PY
```

Transfer only the requested Parquet file and its manifest entry through the
approved file-transfer process. On the target ClickHouse instance, create a
table with the matching schema and load the Parquet file using
`clickhouse-client --query="INSERT INTO <table> FORMAT Parquet" < file.parquet`.
For example, the `game_daily_bars` table should use a `Date` trade date,
`FixedString(64)` instrument key, `String` source/symbol/category fields,
`Decimal(76,38)` prices, nullable adjusted close, and `Decimal(38,0)` volume;
partition by year and order by `(instrument_key, trade_date)`. Keep credentials
in the target environment's secret manager or environment configuration. This
procedure is a portable data handoff only; no production deployment or
database credentials are part of this local project.

Start the default local stack with `make up`, then trigger
`historical_batch_pipeline` in Airflow to run the complete workflow. Its
default sample fraction is `0.05`; set `sample_fraction` to `1.0` to
intentionally process all selected input. Sampling uses a stable hash of
relative source path and row number, so retries select the same rows. DAG
parameters support categories, symbols, relative source files, date ranges,
and Gold product selection. The DAG uses the host Spark Standalone worker for
Bronze and Silver, and ClickHouse for Core/Marts.

Individual stages remain available for task-level debugging as
`historical bronze`, `historical silver`, `historical warehouse`,
`historical marts`, and `historical gold`. `historical gold` exports selected
products from the existing ClickHouse Core/Marts. See the
[infrastructure guide](../infrastructure.md) for startup, resource limits,
credentials, Spark networking, retries, and timeouts.

## Compatibility ClickHouse import

`historical ingest` remains available for compatibility and task-level
debugging. It writes normalized rows to `historical_daily_bars_yearly` and is
separate from the medallion flow. Use the `historical_batch_pipeline` Airflow
DAG for the Silver-backed DWH and ClickHouse Marts.

Initialize ClickHouse after setting application credentials in `.env`:

```bash
make up
make clickhouse-init
```

The compatibility CLI defaults to `data/raw/`. `--categories`, `--symbols`,
and `--files` limit processing; file paths are relative to the selected root:

```bash
python -m stock_market_platform historical discover --root data/raw
python -m stock_market_platform historical validate --root data/raw
python -m stock_market_platform historical report \
  --root data/raw --categories nasdaq nyse --output data/reports/quality.json
python -m stock_market_platform historical ingest \
  --root data/raw --categories nasdaq --batch-size 1000
python -m stock_market_platform historical status --root data/raw
```

`discover` writes inventory JSON; `validate` returns nonzero for invalid rows
or files. `report` succeeds when analysis completes, even if it reports
quality findings. `ingest` writes valid records in bounded batches and reports
processed, inserted, invalid, and file-error counts. Invalid records remain
visible and make the command return nonzero. The compatibility importer uses
SHA-256 file fingerprints and ClickHouse checkpoints; replay preserves
source-row identity. Its `ReplacingMergeTree` deduplicates asynchronously, so
immediate logical deduplication queries must use
`historical_daily_bars_yearly FINAL`.

## Limitations and quality considerations

- Local copies can be stale; they are not a live or guaranteed complete feed.
- The data does not establish point-in-time index membership or a complete
  historical security universe. Survivorship and look-ahead bias remain
  concerns for simulation.
- Category/source labels do not establish authoritative historical exchange
  coverage. Currency, publication time, and vendor lineage are unavailable.
- The meaning, adjustment method, and as-of date of adjusted close are not
  independently verified. Corporate actions and historical revisions cannot
  be reconstructed from these files.
- Decimal parsing preserves supplied text, including upstream floating-point
  artifacts; it cannot recover intended precision.
- Source files should remain immutable. Replacing a Raw file after processing
  requires a deliberate rebuild of affected lake and warehouse data.
- This is daily data only and cannot reproduce intraday ordering, session
  timestamps, or gaps in an intraday feed.

Validation exposes malformed dates/values, OHLC violations, missing values,
row-width/schema errors, and duplicates. A successful parse does not prove
accuracy, completeness, corporate-action correctness, or investment
suitability.
