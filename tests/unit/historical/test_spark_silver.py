import csv
import json
import logging
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock

from pyspark.sql import SparkSession

from stock_market_platform.historical import (
    discover_dataset,
    spark_silver,
    spark_silver_job,
)
from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.spark_silver import (
    SparkSilverTransformer,
    load_silver_rows,
    silver_files,
)


def _write_rows(path: Path, rows: list[tuple[str, ...]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            ("Date", "Low", "Open", "Volume", "High", "Close", "Adjusted Close")
        )
        writer.writerows(rows)


def test_spark_silver_validates_deduplicates_and_is_replay_safe(
    spark_session,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    _write_rows(
        raw_root / "nasdaq" / "ABC.csv",
        [
            ("02-01-2020", "9", "10", "100", "12", "11", "10.5"),
            ("02-01-2020", "9", "10", "100", "12", "11", "10.5"),
            ("not-a-date", "9", "10", "100", "12", "11", "10.5"),
            ("03-01-2020", "9", "10", "100", "9", "11", "10.5"),
        ],
    )
    lake_root = tmp_path / "lake"
    BronzeParquetIngestor(root=lake_root).ingest(discover_dataset(raw_root))
    transformer = SparkSilverTransformer(spark_session, root=lake_root)

    report = transformer.transform()
    manifest_path = lake_root / "silver" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    silver_path = (
        manifest_path.parent / manifest["files"]["nasdaq/ABC.csv"]["output_file"]
    )
    rows = list(load_silver_rows(silver_path))
    repeated = transformer.transform()

    assert report.rows_processed == 4
    assert report.rows_written == 1
    assert report.invalid_rows == 2
    assert report.duplicate_rows == 1
    assert repeated.files_skipped == 1
    assert manifest["quality_summary"]["invalid_rows"] == 2
    assert manifest["quality_summary"]["duplicate_rows"] == 1
    assert manifest["quality_summary"]["issue_counts"]["invalid_date"] == 1
    assert manifest["quality_summary"]["issue_counts"]["invalid_ohlc"] == 1
    assert rows[0]["symbol"] == "ABC"
    assert rows[0]["exchange"] == "NASDAQ"
    trade_date = rows[0]["trade_date"]
    assert isinstance(trade_date, date)
    assert trade_date.isoformat() == "2020-01-02"
    assert rows[0]["source_file"] == "nasdaq/ABC.csv"
    assert rows[0]["source_row"] == 2
    instrument_key = rows[0]["instrument_key"]
    assert isinstance(instrument_key, str)
    assert len(instrument_key) == 64
    assert len(silver_files(lake_root)) == 1


def test_spark_silver_records_short_rows_as_row_width_issues(
    spark_session,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    _write_rows(
        raw_root / "nasdaq" / "ABC.csv",
        [
            ("02-01-2020", "9", "10", "100", "12", "11", "10.5"),
            ("03-01-2020", "9", "10", "100"),
        ],
    )
    lake_root = tmp_path / "lake"
    BronzeParquetIngestor(root=lake_root).ingest(discover_dataset(raw_root))

    report = SparkSilverTransformer(spark_session, root=lake_root).transform()

    assert report.rows_processed == 2
    assert report.rows_written == 1
    assert report.invalid_rows == 1
    assert report.quality_issues["row_width"] == 1


def test_spark_silver_logs_input_progress(caplog, tmp_path: Path) -> None:
    source = tmp_path / "raw" / "nasdaq" / "ABC.csv"
    source.parent.mkdir(parents=True)
    with source.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(("Date", "Open"))
        writer.writerow(("02-01-2020", "10"))
    lake_root = tmp_path / "lake"
    BronzeParquetIngestor(root=lake_root).ingest(discover_dataset(tmp_path / "raw"))

    with caplog.at_level(
        logging.INFO,
        logger="stock_market_platform.historical.spark_silver",
    ):
        report = SparkSilverTransformer(
            cast(SparkSession, None),
            root=lake_root,
        ).transform()

    assert report.files_processed == 1
    assert "Starting Spark Silver transformation: source_files=1" in caplog.text
    assert "Spark Silver progress: input 1/1" in caplog.text
    entry = json.loads(
        (lake_root / "silver" / "manifest.json").read_text(encoding="utf-8")
    )["files"]["nasdaq/ABC.csv"]
    assert entry["status"] == "invalid_schema"


def test_spark_silver_selection_is_deterministic_and_preserves_decimal_text(
    spark_session,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    _write_rows(
        raw_root / "nyse" / "FINE.csv",
        [
            (
                "20200102",
                "6e-23",
                "7.010827745752594e-23",
                "100",
                "8e-23",
                "7.5e-23",
                "7.5e-23",
            ),
            ("2020-01-03", "9", "10", "100", "12", "11", "10.5"),
        ],
    )
    lake_root = tmp_path / "lake"
    BronzeParquetIngestor(root=lake_root).ingest(discover_dataset(raw_root))
    transformer = SparkSilverTransformer(spark_session, root=lake_root)

    first = transformer.transform(
        symbols=("fine",),
        start_date="2020-01-02",
        end_date="2020-01-02",
    )
    manifest_path = lake_root / "silver" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    output_path = (
        manifest_path.parent / manifest["files"]["nyse/FINE.csv"]["output_file"]
    )
    rows = list(load_silver_rows(output_path))
    replay = transformer.transform(
        symbols=("FINE",),
        start_date="2020-01-02",
        end_date="2020-01-02",
    )

    assert first.rows_written == 1
    assert replay.files_skipped == 1
    trade_date = rows[0]["trade_date"]
    assert isinstance(trade_date, date)
    assert trade_date.isoformat() == "2020-01-02"
    open_value = rows[0]["open"]
    assert isinstance(open_value, str)
    assert Decimal(open_value) == Decimal("7.010827745752594e-23")


def test_spark_silver_rejects_reversed_date_range(
    spark_session, tmp_path: Path
) -> None:
    transformer = SparkSilverTransformer(spark_session, root=tmp_path / "lake")

    try:
        transformer.transform(start_date="2020-01-03", end_date="2020-01-02")
    except ValueError as error:
        assert "start_date" in str(error)
    else:
        raise AssertionError("reversed date range must be rejected")


def test_spark_silver_deduplicates_each_ticker_and_tracks_empty_selection(
    spark_session,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    source = raw_root / "delisted" / "assets.csv"
    source.parent.mkdir(parents=True)
    with source.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(("TICKER", "DATE", "LOW", "OPEN", "VOLUME", "HIGH", "CLOSE"))
        writer.writerow(("ABC", "2020-01-02", "9", "10", "100", "12", "11"))
        writer.writerow(("XYZ", "2020-01-02", "9", "10", "100", "12", "11"))
        writer.writerow(("ABC", "2020-01-02", "9", "10", "100", "12", "11"))
    lake_root = tmp_path / "lake"
    BronzeParquetIngestor(root=lake_root).ingest(discover_dataset(raw_root))
    transformer = SparkSilverTransformer(spark_session, root=lake_root)

    report = transformer.transform()
    manifest_path = lake_root / "silver" / "manifest.json"
    entry = json.loads(manifest_path.read_text(encoding="utf-8"))["files"][
        "delisted/assets.csv"
    ]
    rows = list(load_silver_rows(manifest_path.parent / entry["output_file"]))

    assert report.rows_written == 2
    assert report.duplicate_rows == 1
    assert {row["symbol"] for row in rows} == {"ABC", "XYZ"}

    empty_report = transformer.transform(symbols=("MISSING",))
    empty_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert empty_report.rows_written == 0
    assert empty_manifest["files"]["delisted/assets.csv"]["status"] == "complete_empty"
    assert silver_files(lake_root) == ()


def test_spark_silver_batches_compatible_files_without_cross_file_deduplication(
    spark_session,
    monkeypatch,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    for filename in ("first.csv", "second.csv"):
        source = raw_root / "delisted" / filename
        source.parent.mkdir(parents=True, exist_ok=True)
        with source.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(
                ("TICKER", "DATE", "LOW", "OPEN", "VOLUME", "HIGH", "CLOSE")
            )
            volume = "100" if filename == "first.csv" else "101"
            writer.writerow(("ABC", "2020-01-02", "9", "10", volume, "12", "11"))

    lake_root = tmp_path / "lake"
    BronzeParquetIngestor(root=lake_root).ingest(discover_dataset(raw_root))
    process_batch = spark_silver.process_silver_batch
    batch_spy = Mock(wraps=process_batch)
    monkeypatch.setattr(spark_silver, "process_silver_batch", batch_spy)
    report = SparkSilverTransformer(spark_session, root=lake_root).transform()

    manifest = json.loads(
        (lake_root / "silver" / "manifest.json").read_text(encoding="utf-8")
    )
    entries = manifest["files"]
    assert batch_spy.call_count == 1
    assert report.rows_written == 2
    assert entries["delisted/first.csv"]["rows_written"] == 1
    assert entries["delisted/second.csv"]["rows_written"] == 1
    for source_file in ("delisted/first.csv", "delisted/second.csv"):
        output_path = lake_root / "silver" / entries[source_file]["output_file"]
        rows = list(load_silver_rows(output_path))
        assert len(rows) == 1
        assert rows[0]["symbol"] == "ABC"


def test_silver_job_can_continue_after_recording_quality_findings(
    monkeypatch,
    tmp_path: Path,
) -> None:
    report = SimpleNamespace(
        invalid_rows=2,
        duplicate_rows=1,
        model_dump_json=lambda **_: '{"invalid_rows": 2, "duplicate_rows": 1}',
    )
    spark = SimpleNamespace(stop=lambda: None)

    class Transformer:
        def __init__(self, *_: object, **_kwargs: object) -> None:
            del _kwargs

        def transform(self, **_: object) -> SimpleNamespace:
            return report

    monkeypatch.setattr(spark_silver_job, "load_spark_settings", lambda: object())
    monkeypatch.setattr(
        spark_silver_job,
        "create_batch_spark_session",
        lambda _: spark,
    )
    monkeypatch.setattr(spark_silver_job, "SparkSilverTransformer", Transformer)

    selection = spark_silver_job.SilverSelection()
    assert spark_silver_job.run_silver_job(root=tmp_path, selection=selection) == 1
    assert (
        spark_silver_job.run_silver_job(
            root=tmp_path,
            selection=selection,
            continue_on_quality_issues=True,
        )
        == 0
    )
