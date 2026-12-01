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
visible as structured issues; callers decide how to route them. The discovery,
normalization, and quality APIs do not connect to ClickHouse and do not provide
CLI commands; those belong to later milestones.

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
- This is daily data only. It cannot reproduce intraday ordering, market
  session timestamps, or gaps in an intraday feed.

Validation reports expose malformed dates and values, OHLC violations,
missing values, row-width/schema issues, duplicates, category overlaps, and
per-symbol date coverage. A successful parse does not prove market-data
accuracy, completeness, corporate-action correctness, or suitability for
investment decisions.
