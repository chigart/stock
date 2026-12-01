"""Dataset-level quality summaries with disk-backed duplicate detection."""

import hashlib
import itertools
import json
import sqlite3
import tempfile
from collections import Counter
from datetime import date
from pathlib import Path
from typing import TypedDict

from stock_market_platform.historical.models import (
    DataQualityReport,
    DatasetInventory,
    SymbolQualitySummary,
)
from stock_market_platform.historical.normalization import iter_normalized_records


class _MutableSymbolCoverage(TypedDict):
    valid_rows: int
    invalid_rows: int
    min_date: date | None
    max_date: date | None


def _update_symbol_coverage(
    coverage: dict[str, _MutableSymbolCoverage],
    symbol: str,
    *,
    valid_date: date | None,
) -> None:
    summary = coverage.setdefault(
        symbol,
        {"valid_rows": 0, "invalid_rows": 0, "min_date": None, "max_date": None},
    )
    if valid_date is None:
        summary["invalid_rows"] += 1
        return

    summary["valid_rows"] += 1
    min_date = summary["min_date"]
    max_date = summary["max_date"]
    summary["min_date"] = valid_date if min_date is None else min(min_date, valid_date)
    summary["max_date"] = valid_date if max_date is None else max(max_date, valid_date)


def analyze_dataset(inventory: DatasetInventory) -> DataQualityReport:
    """Validate all inventoried files and summarize errors, coverage, and overlap."""
    issue_counts: Counter[str] = Counter()
    category_overlap_counts: Counter[str] = Counter()
    symbol_coverage: dict[str, _MutableSymbolCoverage] = {}
    rows_seen = 0
    valid_rows = 0
    invalid_rows = 0
    file_errors = 0
    duplicate_records = 0
    inconsistent_category_overlaps = 0
    categories_by_symbol: dict[str, set[str]] = {}
    for file in inventory.files:
        categories_by_symbol.setdefault(file.symbol, set()).add(file.category)

    with tempfile.TemporaryDirectory(prefix="historical-quality-") as directory:
        database_path = Path(directory) / "seen-records.sqlite3"
        with sqlite3.connect(database_path) as connection:
            connection.execute("PRAGMA cache_size = -8192")
            connection.execute(
                """
                CREATE TABLE seen (
                    symbol TEXT NOT NULL,
                    trade_date TEXT NOT NULL,
                    category TEXT NOT NULL,
                    bar_fingerprint TEXT NOT NULL,
                    PRIMARY KEY (symbol, trade_date, category)
                )
                """
            )
            for result in iter_normalized_records(inventory):
                if result.source_row is None:
                    file_errors += 1
                else:
                    rows_seen += 1
                for issue in result.issues:
                    issue_counts[issue.code] += 1

                if result.bar is None:
                    if result.source_row is not None:
                        invalid_rows += 1
                        _update_symbol_coverage(
                            symbol_coverage, result.symbol, valid_date=None
                        )
                    continue

                bar = result.bar
                valid_rows += 1
                _update_symbol_coverage(
                    symbol_coverage, bar.symbol, valid_date=bar.trade_date
                )
                fingerprint = hashlib.sha256(
                    json.dumps(
                        [
                            str(bar.open.normalize()),
                            str(bar.high.normalize()),
                            str(bar.low.normalize()),
                            str(bar.close.normalize()),
                            str(bar.volume.normalize()),
                            (
                                str(bar.adjusted_close.normalize())
                                if bar.adjusted_close is not None
                                else None
                            ),
                        ],
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                inserted = connection.execute(
                    """
                    INSERT OR IGNORE INTO seen (
                        symbol, trade_date, category, bar_fingerprint
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (
                        bar.symbol,
                        bar.trade_date.isoformat(),
                        bar.category,
                        fingerprint,
                    ),
                )
                if inserted.rowcount == 0:
                    duplicate_records += 1
                    issue_counts["duplicate_symbol_date"] += 1

            overlapping_symbol_dates = 0
            for categories, fingerprint_count in connection.execute(
                """
                SELECT GROUP_CONCAT(category), COUNT(DISTINCT bar_fingerprint)
                FROM seen
                GROUP BY symbol, trade_date
                HAVING COUNT(*) > 1
                """
            ):
                overlapping_symbol_dates += 1
                category_names = sorted(categories.split(","))
                for first, second in itertools.combinations(category_names, 2):
                    category_overlap_counts[f"{first}|{second}"] += 1
                if fingerprint_count > 1:
                    inconsistent_category_overlaps += 1
            if overlapping_symbol_dates:
                issue_counts["cross_category_overlap"] = overlapping_symbol_dates
            if inconsistent_category_overlaps:
                issue_counts["inconsistent_category_overlap"] = (
                    inconsistent_category_overlaps
                )

    return DataQualityReport(
        files_processed=len(inventory.files),
        rows_seen=rows_seen,
        valid_rows=valid_rows,
        invalid_rows=invalid_rows,
        file_errors=file_errors,
        duplicate_records=duplicate_records,
        overlapping_symbol_dates=overlapping_symbol_dates,
        inconsistent_category_overlaps=inconsistent_category_overlaps,
        category_overlap_counts=dict(sorted(category_overlap_counts.items())),
        symbols_in_multiple_categories={
            symbol: tuple(sorted(categories))
            for symbol, categories in sorted(categories_by_symbol.items())
            if len(categories) > 1
        },
        issue_counts=dict(sorted(issue_counts.items())),
        symbols={
            symbol: SymbolQualitySummary(**summary)
            for symbol, summary in sorted(symbol_coverage.items())
        },
    )
