import csv
import json
from collections.abc import Sequence
from pathlib import Path

import pytest

from stock_market_platform.historical import (
    analyze_dataset,
    build_ingestion_manifest,
    discover_dataset,
    iter_normalized_records,
    write_json_report,
)

_HEADER = (
    "Date",
    "Low",
    "Open",
    "Volume",
    "High",
    "Close",
    "Adjusted Close",
)


def _write_csv(
    path: Path,
    rows: Sequence[Sequence[str]],
    *,
    header: tuple[str, ...] = _HEADER,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(header)
        writer.writerows(rows)


def _bar(
    day: str = "02-01-2020",
    *,
    low: str = "9",
    open_price: str = "10",
    volume: str = "100",
    high: str = "12",
    close: str = "11",
    adjusted_close: str = "10.5",
) -> tuple[str, str, str, str, str, str, str]:
    return day, low, open_price, volume, high, close, adjusted_close


def test_discovery_inventory_filters_and_manifest_are_json_serializable(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    _write_csv(root / "archive" / "sp500" / "aapl.csv", [_bar(), _bar("03-01-2020")])
    _write_csv(root / "archive" / "nasdaq" / "MSFT.csv", [_bar()])

    inventory = discover_dataset(
        root,
        categories=("SP500",),
        symbols=("aapl",),
    )

    assert len(inventory.files) == 1
    item = inventory.files[0]
    assert item.relative_path == "archive/sp500/aapl.csv"
    assert item.category == "sp500"
    assert item.symbol == "AAPL"
    assert item.size_bytes > 0
    assert item.columns == _HEADER
    assert item.row_count == 2
    assert item.min_date is not None
    assert item.max_date is not None
    assert item.min_date.isoformat() == "2020-01-02"
    assert item.max_date.isoformat() == "2020-01-03"

    manifest = build_ingestion_manifest(inventory)
    assert manifest.model_dump(mode="json")["files"][0]["relative_path"] == (
        "archive/sp500/aapl.csv"
    )
    target = tmp_path / "reports" / "manifest.json"
    write_json_report(manifest, target)
    assert (
        json.loads(target.read_text(encoding="utf-8"))["files"][0]["symbol"] == "AAPL"
    )


def test_normalization_preserves_adjusted_close_and_source_lineage(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    _write_csv(root / "archive" / "sp500" / "aapl.csv", [_bar()])

    inventory = discover_dataset(root)
    results = list(iter_normalized_records(inventory))

    assert len(results) == 1
    bar = results[0].bar
    assert bar is not None
    assert bar.trade_date.isoformat() == "2020-01-02"
    assert str(bar.adjusted_close) == "10.5"
    assert bar.source_file == "archive/sp500/aapl.csv"
    assert bar.source_row == 2
    assert bar.category == "sp500"


def test_delisted_source_uses_row_ticker_and_compact_date(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    columns = (
        "DAYS",
        "TICKER",
        "DATE",
        "OPEN",
        "HIGH",
        "LOW",
        "CLOSE",
        "ADJ_CLOSE",
        "VOLUME",
        "CLOSE_MA50",
    )
    _write_csv(
        root / "archive" / "delisted" / "ABC_20200101_20201231_ARANDKEI.csv",
        [("1", "ABC", "20200309", "10", "12", "9", "11", "10.5", "100", "9.5")],
        header=columns,
    )

    inventory = discover_dataset(root)
    result = next(iter_normalized_records(inventory))

    assert inventory.files[0].symbol == "ABC"
    assert result.bar is not None
    assert result.bar.symbol == "ABC"
    assert result.bar.trade_date.isoformat() == "2020-03-09"
    assert result.bar.adjusted_close == 10.5
    assert result.source_columns == columns
    assert result.source_values[-1] == "9.5"


def test_invalid_values_are_reported_without_silent_row_loss(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    invalid = _bar(
        "not-a-date",
        low="12",
        open_price="13",
        volume="-1",
        high="11",
        close="10",
    )
    _write_csv(root / "archive" / "nyse" / "BAD.csv", [invalid])

    inventory = discover_dataset(root)
    result = next(iter_normalized_records(inventory))

    assert result.bar is None
    assert result.source_row == 2
    assert {issue.code for issue in result.issues} == {
        "invalid_date",
        "invalid_volume",
        "invalid_ohlc",
    }

    report = analyze_dataset(inventory)
    assert report.rows_seen == 1
    assert report.invalid_rows == 1
    assert report.valid_rows == 0
    assert report.issue_counts["invalid_date"] == 1


def test_quality_report_counts_duplicates_and_inconsistent_category_overlaps(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    _write_csv(
        root / "archive" / "sp500" / "AAPL.csv",
        [_bar(), _bar()],
    )
    _write_csv(
        root / "archive" / "nasdaq" / "AAPL.csv",
        [_bar(close="11.5")],
    )

    report = analyze_dataset(discover_dataset(root))

    assert report.files_processed == 2
    assert report.rows_seen == 3
    assert report.valid_rows == 3
    assert report.duplicate_records == 1
    assert report.overlapping_symbol_dates == 1
    assert report.inconsistent_category_overlaps == 1
    assert report.category_overlap_counts == {"nasdaq|sp500": 1}
    assert report.symbols_in_multiple_categories == {"AAPL": ("nasdaq", "sp500")}
    coverage = report.symbols["AAPL"]
    assert coverage.min_date is not None
    assert coverage.min_date.isoformat() == "2020-01-02"


def test_schema_errors_are_reported_as_file_errors(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    path = root / "archive" / "nyse" / "BROKEN.csv"
    _write_csv(path, [("02-01-2020", "11")], header=("Date", "Close"))

    inventory = discover_dataset(root)
    assert set(inventory.files[0].missing_columns) == {
        "high",
        "low",
        "open",
        "volume",
    }

    report = analyze_dataset(inventory)
    assert report.rows_seen == 0
    assert report.file_errors == 1
    assert report.issue_counts["missing_columns"] == 1


def test_discovery_rejects_empty_selection(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    _write_csv(root / "archive" / "sp500" / "AAPL.csv", [_bar()])

    with pytest.raises(ValueError, match="No CSV files matched"):
        discover_dataset(root, symbols=("NOT-FOUND",))
