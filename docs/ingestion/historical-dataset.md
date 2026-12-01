# Historical stock-market dataset

## Source, acquisition, and license

The sole planned source for this milestone is Paul Mooney's [Stock Market
Data (NASDAQ, NYSE, S&P500) dataset on Kaggle](https://www.kaggle.com/datasets/paultimothymooney/stock-market-data).
The Kaggle listing describes daily stock-market prices and identifies the
dataset license as **“Other (specified in description)”**. The accessible
listing does not state specific license terms. Kaggle availability is not a
license to redistribute the files: check the dataset description, ask the
uploader if needed, and confirm any underlying provider or exchange terms
before reuse or sharing.

Download the archive manually from Kaggle after reviewing its current terms.
Extract the original CSV files under the ignored local `data/raw/` directory.
The current sample follows this layout:

```text
data/raw/
└── archive/
    ├── forbes2000/<symbol>.csv
    ├── nasdaq/<symbol>.csv
    ├── nyse/<symbol>.csv
    └── sp500/<symbol>.csv
```

Keep the source files unchanged. The discovery API scans nested category
folders, derives the symbol from the CSV filename, and records the path
relative to the selected raw-data root. The `sp500` and `forbes2000` folders
are membership/group categories, not exchanges; a symbol can occur in more
than one category. Do not commit the downloaded data.

## Source format and canonical representation

The observed CSV schema contains `Date`, `Low`, `Open`, `Volume`, `High`,
`Close`, and `Adjusted Close`. Column order is not significant. The date is a
date-only session label, commonly written as `DD-MM-YYYY`; it is not converted
to a UTC timestamp because the source does not identify a timezone or an
intraday event time. Prices and volume are parsed from their textual decimal
values. Adjusted close is retained separately from unadjusted OHLC values.

Each normalized daily bar retains its symbol, source category, relative source
file, and source row number. Rows from different categories are not deduped:
the same symbol/date may be meaningful in multiple source groups. Duplicate
symbol/date records within a category and cross-category overlaps are reported
by the quality analysis.

The Python library API is in `stock_market_platform.historical`:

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

`discover_dataset` accepts optional `categories`, `symbols`, and root-relative
`files` filters. Inventory scans files one row at a time; normalization yields
one result per input row instead of loading the dataset into memory. Results
and reports are Pydantic models and can also be serialized with
`model_dump(mode="json")`. Invalid rows and file-schema problems remain
visible as structured issues.

## ClickHouse ingestion and CLI

The versioned ClickHouse schema includes `historical_daily_bars` and
`historical_ingestion_checkpoints`, separate from the live market tables.
Initialize the schema after starting the local services and configuring the
ClickHouse application credentials in `.env`:

```bash
make up
make clickhouse-init
```

The CLI defaults to `data/raw/`. Use `--root` for another dataset directory;
`--categories`, `--symbols`, and `--files` limit processing (`--files` paths
are relative to the selected root):

```bash
python -m stock_market_platform historical discover --root data/raw
python -m stock_market_platform historical validate --root data/raw
python -m stock_market_platform historical report \
  --root data/raw --categories sp500 nasdaq --output data/reports/quality.json
python -m stock_market_platform historical ingest \
  --root data/raw --categories sp500 --batch-size 1000
python -m stock_market_platform historical status --root data/raw
```

`discover` writes the inventory as JSON; `validate` writes the quality report
and returns a nonzero exit status if rows or files are invalid. `report`
always returns success when analysis completes, even when it reports quality
issues. `ingest` inserts valid rows in bounded batches and reports processed,
inserted, invalid, and file-error counts. Invalid rows are not inserted and
make the command return nonzero; run `validate` to inspect detailed issues.
Each command accepts `--output PATH` to write its JSON result.

Historical prices and adjusted close use `Decimal(38, 18)` and volume uses
`Decimal(38, 0)`. The ingestion table retains the dataset root, relative source
file, and CSV row number. Its `ReplacingMergeTree` identity is
`(trade_date, dataset_root, source_file, source_row)`: repeated imports of an
unchanged file preserve distinct duplicate source rows while making a replay
of each source row logically idempotent. ClickHouse replacement is asynchronous;
queries that need immediate deduplication must read `historical_daily_bars
FINAL`.

The importer fingerprints each source file with SHA-256, streams normalized
rows, and checkpoints the last completed source row in ClickHouse after each
batch. If a batch insert succeeds but its checkpoint write fails, restart
replays the batch; replacement semantics prevent logical duplicates. Completed
files with an unchanged fingerprint are skipped. Invalid rows remain
uncheckpointed from their first invalid row onward so subsequent runs continue
to report them; successful rows may be replayed and are deduplicated.

To run a representative local workflow, install the package, initialize
ClickHouse, then run `discover`, `validate`, `ingest`, and `status` against the
same selected root and filters. Unit tests cover normalization, batching,
resume, replay, and CLI behavior; `make test-clickhouse-integration` exercises
the versioned schema and duplicate handling against the local ClickHouse
service.

The current checkout's end-to-end run used the five available sample CSVs:
discovery and validation found 18,880 rows with no invalid rows or file errors.
Ingestion inserted all 18,880 rows in 21 batches; a second run skipped all
five completed files. A ClickHouse `FINAL` query returned 18,880 logical rows
across five files, covering 1999-11-18 through 2022-12-12. Quality analysis
also reported 5,804 symbol/date overlaps between the `forbes2000` and `sp500`
categories, 5,755 of which have differing bar values. These cross-category
overlaps are reported rather than silently removed. This validates the sample,
not the full Kaggle dataset; acquire the remaining source data before a full
dataset run.

## Limitations and quality considerations

- The Kaggle page describes daily prices and says the dataset is updated
  weekly. Local copies can be stale and are not a live or complete market feed.
- The source does not establish a point-in-time security universe or historical
  index membership. Current symbol lists can introduce survivorship and
  look-ahead bias in historical simulations.
- The category folders overlap and do not provide a complete, authoritative
  exchange classification. The source does not provide per-row exchange,
  currency, publication time, or vendor lineage.
- The meaning, adjustment method, and as-of date of `Adjusted Close` are not
  specified in the accessible listing. Corporate actions and historical
  revisions cannot be independently verified from these files.
- The CSV text can contain floating-point artifacts. Parsing preserves the
  supplied decimal text; it does not reconstruct the upstream source's
  intended precision.
- Source files should remain immutable during ingestion. Replacing rows assumes
  their trade date is stable because ClickHouse partitions historical bars by
  month; if a file is revised and a row's date changes, remove the old data for
  that dataset before reingesting it.
- This is daily data only. It cannot reproduce intraday ordering, market
  session timestamps, or gaps in an intraday feed.

Validation reports expose malformed dates and values, OHLC violations,
missing values, row-width/schema issues, duplicates, category overlaps, and
per-symbol date coverage. A successful parse does not prove market-data
accuracy, completeness, corporate-action correctness, or suitability for
investment decisions.
