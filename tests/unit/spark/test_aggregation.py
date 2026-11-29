from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.aggregation import aggregate_trades
from stock_market_platform.spark.deduplication import deduplicate_market_events
from stock_market_platform.spark.schemas import (
    market_event_schema,
    trade_aggregation_schema,
)


@pytest.fixture
def spark() -> Any:
    session = (
        SparkSession.Builder()
        .master("local[1]")
        .appName("spark-trade-aggregation-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_trade_aggregation_schema_is_stable() -> None:
    fields = {field.name: field.dataType for field in trade_aggregation_schema()}

    assert set(fields) == {
        "event_type",
        "schema_version",
        "aggregation_id",
        "symbol",
        "window_start",
        "window_end",
        "trade_count",
        "total_volume",
        "vwap",
        "min_price",
        "max_price",
        "avg_price",
    }
    assert isinstance(fields["event_type"], StringType)
    assert isinstance(fields["schema_version"], IntegerType)
    assert isinstance(fields["trade_count"], LongType)
    assert all(
        isinstance(fields[name], StringType)
        for name in (
            "aggregation_id",
            "symbol",
            "window_start",
            "window_end",
            "total_volume",
            "vwap",
            "min_price",
            "max_price",
            "avg_price",
        )
    )


def test_trade_aggregation_calculations_windows_duplicates_and_late_events(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    input_schema = StructType(
        [StructField("event", market_event_schema("trade"), True)]
    )
    events = spark.readStream.schema(input_schema).json(str(input_dir))
    settings = SparkSettings(watermark_delay="1 minute")
    deduplicated = deduplicate_market_events(
        events,
        "trade",
        settings,
        preserve_event_time=True,
    )
    aggregations = aggregate_trades(deduplicated)
    aggregation_schema = aggregations.schema["event"].dataType
    assert isinstance(aggregation_schema, StructType)
    assert [(field.name, field.dataType) for field in aggregation_schema.fields] == [
        (field.name, field.dataType) for field in trade_aggregation_schema().fields
    ]
    query = (
        aggregations.writeStream.format("memory")
        .queryName("trade_aggregation_test")
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    batches = [
        [
            _trade("trade-1", "2026-01-02T15:30:20Z", "12.00", "3"),
            _trade("trade-2", "2026-01-02T15:30:10Z", "10.00", "2"),
            _trade("trade-1", "2026-01-02T15:30:20Z", "12.00", "3"),
            _trade("zero-volume", "2026-01-02T15:30:15Z", "5.00", "0", "ZERO"),
        ],
        [
            _trade("trade-3", "2026-01-02T15:30:05Z", "8.00", "5"),
            _trade("boundary-trade", "2026-01-02T15:31:00Z", "20.00", "1"),
        ],
        [
            _trade("watermark-advance", "2026-01-02T15:35:00Z", "1.00", "1"),
        ],
        [
            _trade("late-trade", "2026-01-02T15:30:30Z", "100.00", "1"),
        ],
    ]
    try:
        for index, batch in enumerate(batches):
            with (input_dir / f"batch-{index}.json").open("w") as stream:
                stream.write(
                    "".join(json.dumps({"event": event}) + "\n" for event in batch)
                )
            query.processAllAvailable()
    finally:
        query.stop()

    results = [
        row.event.asDict()
        for row in spark.table("trade_aggregation_test").select("event").collect()
    ]
    by_window = {(row["symbol"], row["window_start"]): row for row in results}
    first_window = by_window[("AAPL", "2026-01-02T15:30:00Z")]

    assert first_window == {
        "event_type": "trade_1m",
        "schema_version": 1,
        "aggregation_id": "AAPL|2026-01-02T15:30:00Z|1 minute",
        "symbol": "AAPL",
        "window_start": "2026-01-02T15:30:00Z",
        "window_end": "2026-01-02T15:31:00Z",
        "trade_count": 3,
        "total_volume": "10.0000000000",
        "vwap": "9.6000000000",
        "min_price": "8.0000000000",
        "max_price": "12.0000000000",
        "avg_price": "10.0000000000",
    }
    assert ("AAPL", "2026-01-02T15:31:00Z") in by_window
    boundary_window = by_window[("AAPL", "2026-01-02T15:31:00Z")]
    assert boundary_window["window_end"] == "2026-01-02T15:32:00Z"
    assert boundary_window["trade_count"] == 1
    assert by_window[("ZERO", "2026-01-02T15:30:00Z")]["vwap"] is None


def _trade(
    trade_id: str,
    event_time: str,
    price: str,
    quantity: str,
    symbol: str = "AAPL",
) -> dict[str, object]:
    return {
        "event_id": f"event-{trade_id}",
        "event_type": "trade",
        "schema_version": 2,
        "source": "alpaca",
        "provider_feed": "iex",
        "event_time": event_time,
        "symbol": symbol,
        "trade_id": trade_id,
        "price": price,
        "quantity": quantity,
        "exchange": "D",
    }
