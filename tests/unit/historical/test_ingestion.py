import csv
import hashlib
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path

import pytest

from stock_market_platform.clickhouse.schema import QueryResult
from stock_market_platform.historical import (
    HistoricalClickHouseIngestor,
    discover_dataset,
    get_ingestion_status,
)
from stock_market_platform.historical.models import HistoricalIngestionFileStatus


class _FakeQueryResult:
    def __init__(self, rows: Sequence[Sequence[object]]) -> None:
        self.result_set = rows


_HEADER = (
    "Date",
    "Low",
    "Open",
    "Volume",
    "High",
    "Close",
    "Adjusted Close",
)


def _write_rows(path: Path, rows: Sequence[Sequence[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(_HEADER)
        writer.writerows(rows)


def _bar(close: str = "11") -> tuple[str, ...]:
    return ("02-01-2020", "9", "10", "100", "12", close, "10.5")


class _FakeClickHouseClient:
    def __init__(self) -> None:
        self.bars: dict[tuple[str, str, int], Sequence[object]] = {}
        self.checkpoints: dict[tuple[str, str], Sequence[object]] = {}
        self.bar_inserts = 0
        self.fail_bar_insert_at: int | None = None

    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult:
        assert "FROM historical_ingestion_checkpoints FINAL" in query
        assert parameters is not None
        checkpoint = self.checkpoints.get(
            (str(parameters["dataset_root"]), str(parameters["source_file"]))
        )
        return _FakeQueryResult([] if checkpoint is None else [checkpoint])

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[object]],
        column_names: Sequence[str],
    ) -> None:
        row_indexes = {column: index for index, column in enumerate(column_names)}
        if table == "historical_daily_bars_yearly":
            self.bar_inserts += 1
            for row in rows:
                source_row = row[row_indexes["source_row"]]
                if type(source_row) is not int:
                    raise AssertionError("source_row must be an integer")
                key = (
                    str(row[row_indexes["dataset_root"]]),
                    str(row[row_indexes["source_file"]]),
                    source_row,
                )
                self.bars[key] = row
            if self.bar_inserts == self.fail_bar_insert_at:
                raise OSError("simulated ClickHouse insert failure after insert")
            return

        assert table == "historical_ingestion_checkpoints"
        row = rows[0]
        self.checkpoints[
            (str(row[row_indexes["dataset_root"]]), str(row[row_indexes["source_file"]]))
        ] = (
            row[row_indexes["file_fingerprint"]],
            row[row_indexes["last_source_row"]],
            row[row_indexes["completed"]],
        )


def test_ingestion_batches_and_repeated_runs_preserve_source_row_identity(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    _write_rows(
        root / "sp500" / "AAPL.csv",
        [_bar(), _bar(), _bar("11.5")],
    )
    inventory = discover_dataset(root)
    client = _FakeClickHouseClient()
    ingestor = HistoricalClickHouseIngestor(client, batch_size=2)

    first = ingestor.ingest(inventory)
    second = ingestor.ingest(inventory)

    assert first.rows_processed == 3
    assert first.rows_inserted == 3
    assert first.batches_inserted == 2
    assert first.files_skipped == 0
    assert second.files_processed == 0
    assert second.files_skipped == 1
    assert second.rows_inserted == 0
    assert len(client.bars) == 3
    assert {key[2] for key in client.bars} == {2, 3, 4}
    assert len(client.checkpoints) == 1
    assert next(iter(client.checkpoints.values()))[2] is True


def test_ingestion_accepts_fixed_string_checkpoint_fingerprints(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    _write_rows(root / "sp500" / "AAPL.csv", [_bar()])
    inventory = discover_dataset(root)
    client = _FakeClickHouseClient()
    fingerprint = hashlib.sha256(
        (root / "sp500" / "AAPL.csv").read_bytes()
    ).hexdigest()
    client.checkpoints[(str(root.resolve()), "sp500/AAPL.csv")] = (
        fingerprint.encode("ascii"),
        2,
        True,
    )

    report = HistoricalClickHouseIngestor(client).ingest(inventory)

    assert report.files_skipped == 1
    assert report.rows_inserted == 0


def test_ingestion_resumes_after_completed_checkpoint_and_replays_failed_batch(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    _write_rows(root / "nyse" / "AAPL.csv", [_bar(), _bar("11.25"), _bar("11.5")])
    inventory = discover_dataset(root)
    client = _FakeClickHouseClient()
    client.fail_bar_insert_at = 2
    ingestor = HistoricalClickHouseIngestor(client, batch_size=1)

    with pytest.raises(OSError, match="simulated ClickHouse insert failure"):
        ingestor.ingest(inventory)

    checkpoint = next(iter(client.checkpoints.values()))
    assert checkpoint[1] == 2
    assert checkpoint[2] is False

    client.fail_bar_insert_at = None
    resumed = ingestor.ingest(inventory)

    assert resumed.rows_processed == 2
    assert resumed.rows_inserted == 2
    assert len(client.bars) == 3
    assert {key[2] for key in client.bars} == {2, 3, 4}
    assert next(iter(client.checkpoints.values()))[2] is True


def test_ingestion_replays_uncheckpointed_insert_without_duplicate_source_rows(
    tmp_path: Path,
) -> None:
    root = tmp_path / "raw"
    _write_rows(root / "nasdaq" / "AAPL.csv", [_bar()])
    inventory = discover_dataset(root)
    client = _FakeClickHouseClient()
    client.fail_bar_insert_at = 1
    ingestor = HistoricalClickHouseIngestor(client, batch_size=1)

    with pytest.raises(OSError, match="simulated ClickHouse insert failure after insert"):
        ingestor.ingest(inventory)

    client.fail_bar_insert_at = None
    ingestor.ingest(inventory)

    assert len(client.bars) == 1
    assert len(client.checkpoints) == 1
    assert next(iter(client.checkpoints.values()))[2] is True


def test_ingestor_rejects_nonpositive_batch_size() -> None:
    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        HistoricalClickHouseIngestor(_FakeClickHouseClient(), batch_size=0)


def test_invalid_rows_remain_visible_after_ingestion_retries(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    _write_rows(root / "sp500" / "AAPL.csv", [_bar(), ("bad-date", *(_bar()[1:]))])
    inventory = discover_dataset(root)
    client = _FakeClickHouseClient()
    ingestor = HistoricalClickHouseIngestor(client, batch_size=1)

    first = ingestor.ingest(inventory)
    second = ingestor.ingest(inventory)

    assert first.invalid_rows == second.invalid_rows == 1
    assert first.issue_counts == second.issue_counts == {"invalid_date": 1}
    assert next(iter(client.checkpoints.values()))[2] is False
    assert len(client.bars) == 1


def test_status_reads_typed_checkpoint_rows() -> None:
    updated_at = datetime.now(timezone.utc)

    class StatusClient:
        def query(
            self,
            query: str,
            parameters: Mapping[str, object] | None = None,
        ) -> QueryResult:
            assert "FROM historical_ingestion_checkpoints FINAL" in query
            assert parameters == {"dataset_root": "/data/raw"}
            return _FakeQueryResult(
                [
                    (
                        "/data/raw",
                        "sp500/AAPL.csv",
                        "0" * 64,
                        42,
                        True,
                        updated_at,
                    )
                ]
            )

    status = get_ingestion_status(
        StatusClient(), dataset_root="/data/raw"
    )

    assert len(status) == 1
    assert status[0].source_file == "sp500/AAPL.csv"
    assert status[0].last_source_row == 42
    assert status[0].updated_at == updated_at


def test_status_normalizes_naive_clickhouse_datetime_to_utc() -> None:
    status = HistoricalIngestionFileStatus(
        dataset_root="/data/raw",
        source_file="sp500/AAPL.csv",
        file_fingerprint="0" * 64,
        last_source_row=42,
        completed=True,
        updated_at=datetime(2026, 1, 1),
    )

    assert status.updated_at.tzinfo == timezone.utc
