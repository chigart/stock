import csv
import json
from pathlib import Path

import pyarrow.parquet as pq

from stock_market_platform.historical import bronze as bronze_module
from stock_market_platform.historical import discover_dataset
from stock_market_platform.historical.bronze import BronzeParquetIngestor


def _write_csv(path: Path, header: tuple[str, ...], rows: list[tuple[str, ...]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(header)
        writer.writerows(rows)


def test_bronze_preserves_delisted_source_rows_and_is_idempotent(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level("INFO")
    raw_root = tmp_path / "raw"
    header = ("TICKER", "DATE", "OPEN", "HIGH", "LOW", "CLOSE", "ADJ_CLOSE", "VOLUME")
    values = ("ABC", "20200309", "10", "12", "9", "11", "10.5", "100")
    _write_csv(
        raw_root / "archive" / "delisted" / "ABC_2020_2021.csv",
        header,
        [values],
    )
    ingestor = BronzeParquetIngestor(root=tmp_path / "lake", batch_size=1)
    inventory = discover_dataset(raw_root)

    first = ingestor.ingest(inventory)
    manifest_path = tmp_path / "lake" / "bronze" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    file_entry = manifest["files"]["archive/delisted/ABC_2020_2021.csv"]
    parquet_path = manifest_path.parent / file_entry["output_file"]
    row = pq.read_table(parquet_path).to_pylist()[0]
    second = ingestor.ingest(inventory)

    assert first.rows_written == 1
    assert second.files_skipped == 1
    assert row["source_dataset"] == "arandkei-delisted-assets-archive"
    assert row["symbol"] == "ABC"
    assert row["source_columns"] == list(header)
    assert row["source_values"] == list(values)
    assert file_entry["source_columns"] == list(header)
    assert manifest["schema"][0]["name"] == "source_dataset"
    assert "Starting Bronze ingestion" in caplog.text
    assert "files_processed=1 files_skipped=0" in caplog.text
    assert "files_processed=0 files_skipped=1" in caplog.text


def test_bronze_sample_selection_is_deterministic_and_bounded(
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    header = ("Date", "Open", "High", "Low", "Close", "Volume")
    rows = [
        (f"{day:02d}-01-2020", "10", "12", "9", "11", "100")
        for day in range(1, 101)
    ]
    _write_csv(raw_root / "nasdaq" / "ABC.csv", header, rows)

    report = BronzeParquetIngestor(root=tmp_path / "lake").ingest(
        discover_dataset(raw_root),
        sample_fraction=0.05,
    )

    assert report.rows_processed == report.rows_written
    assert 1 <= report.rows_written <= 10


def test_bronze_progress_logs_are_throttled_independently_of_batch_size(
    tmp_path: Path,
    monkeypatch,
    caplog,
) -> None:
    caplog.set_level("INFO")
    monkeypatch.setattr(bronze_module, "_PROGRESS_LOG_INTERVAL", 3)
    raw_root = tmp_path / "raw"
    rows = [
        (f"{day:02d}-01-2020", "10", "12", "9", "11", "100")
        for day in range(1, 11)
    ]
    _write_csv(
        raw_root / "nasdaq" / "ABC.csv",
        ("Date", "Open", "High", "Low", "Close", "Volume"),
        rows,
    )

    BronzeParquetIngestor(root=tmp_path / "lake", batch_size=1).ingest(
        discover_dataset(raw_root)
    )

    progress_logs = [
        record.message
        for record in caplog.records
        if "Bronze file progress" in record.message
    ]
    assert len(progress_logs) == 3


def test_bronze_file_progress_logs_are_throttled(
    tmp_path: Path,
    monkeypatch,
    caplog,
) -> None:
    caplog.set_level("INFO")
    monkeypatch.setattr(bronze_module, "_FILE_PROGRESS_INTERVAL", 2)
    raw_root = tmp_path / "raw"
    header = ("Date", "Open", "High", "Low", "Close", "Volume")
    row = ("02-01-2020", "10", "12", "9", "11", "100")
    for symbol in ("AAA", "BBB", "CCC", "DDD", "EEE"):
        _write_csv(raw_root / "nasdaq" / f"{symbol}.csv", header, [row])

    BronzeParquetIngestor(root=tmp_path / "lake").ingest(
        discover_dataset(raw_root)
    )

    progress_logs = [
        record.getMessage()
        for record in caplog.records
        if "Bronze progress:" in record.getMessage()
    ]
    assert len(progress_logs) == 2
    assert "files_completed=2/5" in progress_logs[0]
    assert "files_completed=4/5" in progress_logs[1]
