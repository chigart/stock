import csv
import json
from pathlib import Path

import pyarrow.parquet as pq

from stock_market_platform.historical import discover_dataset
from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.spark_bronze import SparkBronzeIngestor


def _write_csv(
    path: Path, header: tuple[str, ...], rows: list[tuple[str, ...]]
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(header)
        writer.writerows(rows)


def _rows_by_file(lake_root: Path) -> dict[str, list[dict[str, object]]]:
    manifest_path = lake_root / "bronze" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    rows_by_file = {}
    for source_file, entry in manifest["files"].items():
        parquet_path = manifest_path.parent / entry["output_file"]
        rows_by_file[source_file] = pq.read_table(parquet_path).to_pylist()
    return rows_by_file


def test_spark_bronze_matches_python_output_and_skips_unchanged_files(
    tmp_path: Path,
    spark_session,
) -> None:
    raw_root = tmp_path / "raw"
    _write_csv(
        raw_root / "nasdaq" / "ABC.csv",
        ("TICKER", "DATE", "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME"),
        [
            ("", "20200101", "10", "12", "9", "11", "100"),
            ("ALT", "20200102", "11", "13", "10", "12", "200"),
            ("ALT", "20200103", "12", "14", "11", "13", "300"),
        ],
    )
    _write_csv(
        raw_root / "nyse" / "XYZ.csv",
        ("DATE", "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME"),
        [
            ("20200101", "20", "22", "19", "21", "400"),
            ("20200102", "21", "23", "20", "22", "500"),
        ],
    )
    inventory = discover_dataset(raw_root)

    python_root = tmp_path / "python"
    python_report = BronzeParquetIngestor(root=python_root).ingest(
        inventory, sample_fraction=1.0
    )
    spark_ingestor = SparkBronzeIngestor(spark_session, root=tmp_path / "spark")
    spark_report = spark_ingestor.ingest(raw_root, sample_fraction=1.0)
    spark_rows = _rows_by_file(tmp_path / "spark")
    python_rows = _rows_by_file(python_root)

    for source_file, rows in spark_rows.items():
        assert [
            {key: value for key, value in row.items() if key != "ingested_at"}
            for row in rows
        ] == [
            {key: value for key, value in row.items() if key != "ingested_at"}
            for row in python_rows[source_file]
        ]
    assert spark_report.rows_written == python_report.rows_written == 5
    assert spark_report.files_processed == 2
    assert spark_ingestor.ingest(raw_root, sample_fraction=1.0).files_skipped == 2
    assert not list((tmp_path / "spark" / "bronze").glob(".bronze-*"))
