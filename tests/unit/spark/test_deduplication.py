from __future__ import annotations

import importlib
import json
from pathlib import Path
from typing import Any, cast

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql.streaming.listener import StreamingQueryProgress
from pyspark.sql.types import StringType, StructField, StructType

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.deduplication import deduplicate_market_events
from stock_market_platform.spark.metrics import dropped_late_rows
from stock_market_platform.spark.schemas import MarketEventType, market_event_schema


class _Expression:
    def __init__(self, value: str) -> None:
        self.value = value


class _Functions:
    def col(self, name: str) -> _Expression:
        return _Expression(name)

    def try_to_timestamp(self, value: _Expression) -> _Expression:
        return _Expression(f"try_to_timestamp({value.value})")

    def to_json(self, value: _Expression) -> _Expression:
        return _Expression(f"to_json({value.value})")


class _Schema:
    def __init__(self, fields: set[str]) -> None:
        self._event_type = StructType(
            [StructField(field, StringType(), True) for field in sorted(fields)]
        )

    def __getitem__(self, name: str) -> Any:
        assert name == "event"
        return type("StructField", (), {"dataType": self._event_type})()


class _Frame:
    def __init__(self, fields: set[str]) -> None:
        self.columns = ["event", "source_topic"]
        self.schema = _Schema(fields)
        self.added_columns: dict[str, _Expression] = {}
        self.watermark: tuple[str, str] | None = None
        self.deduplication_columns: list[str] | None = None
        self.dropped_columns: tuple[str, ...] = ()

    def withColumn(self, name: str, expression: _Expression) -> _Frame:
        self.added_columns[name] = expression
        return self

    def withWatermark(self, column: str, delay: str) -> _Frame:
        self.watermark = (column, delay)
        return self

    def dropDuplicatesWithinWatermark(self, columns: list[str]) -> _Frame:
        self.deduplication_columns = columns
        return self

    def drop(self, *columns: str) -> _Frame:
        self.dropped_columns = columns
        return self


_EVENT_FIELDS: dict[MarketEventType, set[str]] = {
    "trade": {"event_time", "source", "provider_feed", "symbol", "trade_id"},
    "quote": {
        "event_time",
        "source",
        "provider_feed",
        "symbol",
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "bid_exchange",
        "ask_exchange",
        "conditions",
        "tape",
    },
    "bar": {
        "event_time",
        "source",
        "provider_feed",
        "symbol",
        "interval",
        "window_start",
    },
}

_DEDUPLICATION_COLUMNS: dict[MarketEventType, list[str]] = {
    "trade": [
        "_dedup_source",
        "_dedup_provider_feed",
        "_dedup_symbol",
        "_dedup_trade_id",
    ],
    "quote": [
        "_dedup_source",
        "_dedup_provider_feed",
        "_dedup_symbol",
        "_dedup_event_time",
        "_dedup_bid_price",
        "_dedup_ask_price",
        "_dedup_bid_size",
        "_dedup_ask_size",
        "_dedup_bid_exchange",
        "_dedup_ask_exchange",
        "_dedup_conditions",
        "_dedup_tape",
    ],
    "bar": [
        "_dedup_source",
        "_dedup_provider_feed",
        "_dedup_symbol",
        "_dedup_interval",
        "_dedup_window_start",
    ],
}


@pytest.fixture
def spark() -> Any:
    session = (
        SparkSession.Builder().master("local[1]")
        .appName("spark-deduplication-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.mark.parametrize("event_type", ["trade", "quote", "bar"])
def test_deduplication_uses_event_specific_keys_and_watermark(
    monkeypatch: pytest.MonkeyPatch,
    event_type: MarketEventType,
) -> None:
    sql_module = importlib.import_module("pyspark.sql")
    monkeypatch.setattr(sql_module, "functions", _Functions())
    frame = _Frame(_EVENT_FIELDS[event_type])
    settings = SparkSettings(watermark_delay="5 minutes")

    result = deduplicate_market_events(cast(Any, frame), event_type, settings)

    assert result is frame
    assert frame.watermark == ("_dedup_event_time", "5 minutes")
    assert frame.deduplication_columns == _DEDUPLICATION_COLUMNS[event_type]
    assert frame.added_columns["_dedup_event_time"].value == (
        "try_to_timestamp(event.event_time)"
    )
    assert "_dedup_event_time" in frame.dropped_columns
    assert "event" in frame.columns


def test_trade_duplicates_within_watermark_are_removed_even_out_of_order(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    schema = StructType([StructField("event", market_event_schema("trade"), True)])
    events = spark.readStream.schema(schema).json(str(input_dir))
    deduplicated = deduplicate_market_events(
        events, "trade", SparkSettings(watermark_delay="5 minutes")
    )
    query = (
        deduplicated.writeStream.format("memory")
        .queryName("trade_deduplication_test")
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        for index, batch in enumerate(
            [
                [_trade("provider-trade-1", "2026-01-02T15:30:02Z")],
                [
                    _trade("provider-trade-1", "2026-01-02T15:30:00Z"),
                    _trade("provider-trade-2", "2026-01-02T15:30:01Z"),
                ],
            ]
        ):
            with (input_dir / f"batch-{index}.json").open("w") as stream:
                stream.write(
                    "".join(json.dumps({"event": event}) + "\n" for event in batch)
                )
            query.processAllAvailable()
    finally:
        query.stop()

    trade_ids = {
        row.trade_id
        for row in spark.table("trade_deduplication_test")
        .select("event.trade_id")
        .collect()
    }
    assert trade_ids == {"provider-trade-1", "provider-trade-2"}


def test_trade_arriving_beyond_watermark_is_dropped_and_counted(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    schema = StructType([StructField("event", market_event_schema("trade"), True)])
    events = spark.readStream.schema(schema).json(str(input_dir))
    deduplicated = deduplicate_market_events(
        events, "trade", SparkSettings(watermark_delay="2 minutes")
    )
    query = (
        deduplicated.writeStream.format("memory")
        .queryName("late_trade_deduplication_test")
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        batches = [
            [_trade("trade-current", "2026-01-02T15:30:00Z")],
            [_trade("trade-advance-watermark", "2026-01-02T15:35:00Z")],
            [_trade("trade-too-late", "2026-01-02T15:30:30Z")],
        ]
        progress = []
        for index, batch in enumerate(batches):
            with (input_dir / f"batch-{index}.json").open("w") as stream:
                stream.write(
                    "".join(json.dumps({"event": event}) + "\n" for event in batch)
                )
            query.processAllAvailable()
            progress.extend(query.recentProgress)
    finally:
        query.stop()

    trade_ids = {
        row.trade_id
        for row in spark.table("late_trade_deduplication_test")
        .select("event.trade_id")
        .collect()
    }
    late_row_count = sum(
        dropped_late_rows(StreamingQueryProgress.fromJson(batch)) for batch in progress
    )
    assert trade_ids == {"trade-current", "trade-advance-watermark"}
    assert late_row_count == 1


def test_quote_fingerprint_serializes_conditions_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql_module = importlib.import_module("pyspark.sql")
    monkeypatch.setattr(sql_module, "functions", _Functions())
    frame = _Frame(_EVENT_FIELDS["quote"])

    deduplicate_market_events(cast(Any, frame), "quote", SparkSettings())

    assert frame.added_columns["_dedup_conditions"].value == (
        "to_json(event.conditions)"
    )


def test_deduplication_rejects_missing_identity_fields() -> None:
    frame = _Frame({"event_time", "symbol"})

    with pytest.raises(ValueError, match="missing deduplication fields"):
        deduplicate_market_events(cast(Any, frame), "trade", SparkSettings())


def _trade(trade_id: str, event_time: str) -> dict[str, object]:
    return {
        "event_id": f"event-{trade_id}",
        "event_type": "trade",
        "schema_version": 2,
        "source": "alpaca",
        "provider_feed": "iex",
        "event_time": event_time,
        "symbol": "AAPL",
        "trade_id": trade_id,
        "price": "12.50",
        "quantity": "10",
        "exchange": "D",
    }
