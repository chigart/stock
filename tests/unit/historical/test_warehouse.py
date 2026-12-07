import csv
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path

from stock_market_platform.clickhouse.schema import QueryResult
from stock_market_platform.historical import discover_dataset
from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.spark_silver import SparkSilverTransformer
from stock_market_platform.historical.warehouse import load_silver_to_clickhouse


class _QueryResult:
    def __init__(self, rows: Sequence[Sequence[object]]) -> None:
        self.result_set = rows


class _FakeWarehouseClient:
    def __init__(self) -> None:
        self.checkpoints: dict[str, tuple[str, bool]] = {}
        self.inserts: list[tuple[str, list[Sequence[object]]]] = []

    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult:
        assert "staging_historical_load_checkpoints FINAL" in query
        assert parameters is not None
        checkpoint = self.checkpoints.get(str(parameters["source_file"]))
        return _QueryResult([] if checkpoint is None else [checkpoint])

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[object]],
        column_names: Sequence[str],
    ) -> None:
        self.inserts.append((table, list(rows)))
        if table == "staging_historical_load_checkpoints":
            indexes = {column: index for index, column in enumerate(column_names)}
            for row in rows:
                self.checkpoints[str(row[indexes["source_file"]])] = (
                    str(row[indexes["file_fingerprint"]]),
                    bool(row[indexes["completed"]]),
                )


def test_warehouse_loads_dimensions_and_replays_idempotently(
    spark_session,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    source = raw_root / "nyse" / "ABC.csv"
    source.parent.mkdir(parents=True)
    with source.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            ("Date", "Open", "High", "Low", "Close", "Volume", "Adjusted Close")
        )
        writer.writerow(("02-01-2020", "10", "12", "9", "11", "100", "10.5"))
    BronzeParquetIngestor(root=tmp_path / "lake").ingest(discover_dataset(raw_root))
    SparkSilverTransformer(spark_session, root=tmp_path / "lake").transform()
    client = _FakeWarehouseClient()

    first = load_silver_to_clickhouse(client, root=tmp_path / "lake")
    second = load_silver_to_clickhouse(client, root=tmp_path / "lake")

    tables = [table for table, _ in client.inserts]
    assert first.rows_written == 1
    assert first.files_processed == 1
    assert second.files_skipped == 1
    assert second.rows_written == 0
    assert "staging_historical_bars_yearly" not in tables
    assert tables.count("core_fact_daily_bars_yearly") == 1
    assert tables.count("staging_historical_load_checkpoints") == 1
    dimension_row = next(
        rows[0] for table, rows in client.inserts if table == "core_dim_instrument"
    )
    fact_row = next(
        rows[0]
        for table, rows in client.inserts
        if table == "core_fact_daily_bars_yearly"
    )
    assert dimension_row[0] == fact_row[0]
    assert dimension_row[5:7] == (date(2020, 1, 2), date(2020, 1, 2))
    assert dimension_row[7] == ["nyse/ABC.csv"]


def test_warehouse_splits_batches_at_year_partition_limit(
    spark_session,
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "raw"
    source = raw_root / "nyse" / "ABC.csv"
    source.parent.mkdir(parents=True)
    with source.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            ("Date", "Open", "High", "Low", "Close", "Volume", "Adjusted Close")
        )
        for year in range(1900, 2025):
            writer.writerow(
                (
                    date(year, 1, 2).strftime("%m-%d-%Y"),
                    "10",
                    "12",
                    "9",
                    "11",
                    "100",
                    "10.5",
                )
            )
    BronzeParquetIngestor(root=tmp_path / "lake").ingest(discover_dataset(raw_root))
    SparkSilverTransformer(spark_session, root=tmp_path / "lake").transform()
    client = _FakeWarehouseClient()

    report = load_silver_to_clickhouse(client, root=tmp_path / "lake", batch_size=500)

    assert report.rows_written == 125
    batches = [
        rows for table, rows in client.inserts if table == "core_fact_daily_bars_yearly"
    ]
    assert sum(len(rows) for rows in batches) == 125
    for rows in batches:
        years = set()
        for row in rows:
            assert isinstance(row[7], date)
            years.add(row[7].year)
        assert len(years) <= 100
