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
| Gold | Not materialized | Add curated Parquet products only for a concrete reusable-data consumer |
| Core | ClickHouse | Conformed instrument/date dimensions and daily-bar fact |
| Marts | ClickHouse | Daily market performance, instrument performance, and daily trading volume |

Bronze files are partitioned by source category and symbol. Rows include source
dataset, relative filename, symbol, category, source row, UTC ingestion time,
dataset version, and original source fields. SHA-256 source fingerprints,
schema versions, row counts, source files, and ingestion status are recorded
in atomic manifests. Parquet writes use bounded batches and temporary files
that are atomically finalized. Re-running an unchanged file, schema, and
sample selection skips completed output.

Silver validates required fields, numeric values, positive prices,
nonnegative whole-share volume, OHLC relationships, and row widths. Invalid
records are excluded from Silver and counted by issue code in its manifest.
Prices and adjusted close use `Decimal(76,38)`; volume uses `Decimal(38,0)`.
Instrument keys are stable hashes of source dataset, category, and symbol.
The exchange dimension is known only for the NASDAQ/NYSE source categories;
delisted records are not assigned an inferred exchange.
ClickHouse facts and daily marts are partitioned by year to keep local insert
batches within ClickHouse's partition and part-count limits.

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

Start ClickHouse and initialize the schema before running the full flow. Use a
deterministic 5% row sample for bounded end-to-end validation:

```bash
make up
make clickhouse-init
python -m stock_market_platform historical run \
  --root data/raw --lake-root data --sample-fraction 0.05 --batch-size 10000
```

The fraction uses a stable hash of relative source path and row number, so
reruns select the same sample. The default is `1.0`; omit `--sample-fraction`
only when intentionally processing all selected input. Individual steps are
available as `historical bronze`, `historical silver`,
`historical warehouse`, and `historical marts`. Marts are stored only in
ClickHouse. Materialize lake Gold Parquet products only when a consumer needs
a portable, reusable curated dataset. Existing `data/gold/` files from older
runs are left untouched and are no longer refreshed.

## Compatibility ClickHouse import

`historical ingest` remains available for compatibility. It writes normalized
rows to `historical_daily_bars_yearly` and is separate from the
medallion flow; use `historical run` for the Silver-backed DWH and ClickHouse
Marts.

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
