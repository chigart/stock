import csv
import json
from pathlib import Path

import pyarrow.parquet as pq

from stock_market_platform.historical import discover_dataset
from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.silver import SilverParquetTransformer


def _write_rows(path: Path, rows: list[tuple[str, ...]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            ("Date", "Low", "Open", "Volume", "High", "Close", "Adjusted Close")
        )
        writer.writerows(rows)


def test_silver_normalizes_deduplicates_and_preserves_lineage(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    _write_rows(
        raw_root / "nasdaq" / "ABC.csv",
        [
            ("02-01-2020", "9", "10", "100", "12", "11", "10.5"),
            ("02-01-2020", "9", "10", "100", "12", "11", "10.5"),
            ("not-a-date", "9", "10", "100", "12", "11", "10.5"),
        ],
    )
    inventory = discover_dataset(raw_root)
    BronzeParquetIngestor(root=tmp_path / "lake").ingest(inventory)
    transformer = SilverParquetTransformer(root=tmp_path / "lake")

    report = transformer.transform()
    manifest_path = tmp_path / "lake" / "silver" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    entry = manifest["files"]["nasdaq/ABC.csv"]
    silver_path = manifest_path.parent / entry["output_file"]
    rows = pq.read_table(silver_path).to_pylist()
    repeated = transformer.transform()
    updated_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert report.rows_processed == 3
    assert report.rows_written == 1
    assert report.invalid_rows == 1
    assert report.duplicate_rows == 1
    assert repeated.files_skipped == 1
    assert updated_manifest["quality_summary"]["invalid_rows"] == 1
    assert updated_manifest["quality_summary"]["duplicate_rows"] == 1
    assert rows[0]["symbol"] == "ABC"
    assert rows[0]["exchange"] == "NASDAQ"
    assert rows[0]["trade_date"].isoformat() == "2020-01-02"
    assert rows[0]["source_file"] == "nasdaq/ABC.csv"
    assert rows[0]["source_row"] == 2
    assert len(rows[0]["instrument_key"]) == 64


def test_silver_preserves_scientific_notation_precision(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    _write_rows(
        raw_root / "nasdaq" / "FINE.csv",
        [
            (
                "02-01-2020",
                "6e-23",
                "7.010827745752594e-23",
                "100",
                "8e-23",
                "7.5e-23",
                "7.5e-23",
            )
        ],
    )
    BronzeParquetIngestor(root=tmp_path / "lake").ingest(
        discover_dataset(raw_root)
    )
    SilverParquetTransformer(root=tmp_path / "lake").transform()
    manifest_path = tmp_path / "lake" / "silver" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    entry = manifest["files"]["nasdaq/FINE.csv"]
    row = pq.read_table(manifest_path.parent / entry["output_file"]).to_pylist()[0]

    assert row["open"].normalize() == type(row["open"])("7.010827745752594e-23")
