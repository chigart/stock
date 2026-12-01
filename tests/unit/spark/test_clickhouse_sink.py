from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import pytest

from stock_market_platform.config import ClickHouseSettings, SparkSettings
from stock_market_platform.spark import clickhouse_sink
from stock_market_platform.spark.clickhouse_sink import (
    map_event_to_clickhouse_row,
    write_clickhouse_stream,
)

_EVENT_ID = "123e4567-e89b-12d3-a456-426614174000"


@pytest.mark.parametrize(
    ("dataset", "event", "expected"),
    [
        (
            "trade",
            {
                "event_id": _EVENT_ID,
                "event_type": "trade",
                "schema_version": 2,
                "source": "synthetic",
                "provider_feed": None,
                "event_time": "2026-01-02T15:30:10.123456-05:00",
                "received_at": None,
                "symbol": "AAPL",
                "trade_id": "trade-1",
                "price": "123.4500000001",
                "quantity": "0.2500000000",
                "exchange": "D",
                "currency": None,
                "conditions": None,
                "tape": None,
            },
            (
                UUID(_EVENT_ID),
                2,
                "synthetic",
                None,
                datetime(2026, 1, 2, 20, 30, 10, 123456, tzinfo=timezone.utc),
                None,
                "AAPL",
                "trade-1",
                Decimal("123.4500000001"),
                Decimal("0.2500000000"),
                "D",
                None,
                [],
                None,
            ),
        ),
        (
            "quote",
            {
                "event_id": _EVENT_ID,
                "event_type": "quote",
                "schema_version": 2,
                "source": "alpaca",
                "provider_feed": "iex",
                "event_time": "2026-01-02T20:30:10Z",
                "received_at": "2026-01-02T20:30:10.000001Z",
                "symbol": "MSFT",
                "bid_price": "10.0000000001",
                "ask_price": "11.0000000001",
                "bid_size": "2",
                "ask_size": "3",
                "bid_exchange": "D",
                "ask_exchange": "Q",
                "currency": "USD",
                "conditions": ["R"],
                "tape": "C",
            },
            (
                UUID(_EVENT_ID),
                2,
                "alpaca",
                "iex",
                datetime(2026, 1, 2, 20, 30, 10, tzinfo=timezone.utc),
                datetime(2026, 1, 2, 20, 30, 10, 1, tzinfo=timezone.utc),
                "MSFT",
                Decimal("10.0000000001"),
                Decimal("11.0000000001"),
                Decimal("2"),
                Decimal("3"),
                "D",
                "Q",
                "USD",
                ["R"],
                "C",
            ),
        ),
        (
            "bar",
            {
                "event_id": _EVENT_ID,
                "event_type": "bar",
                "schema_version": 2,
                "source": "synthetic",
                "provider_feed": None,
                "received_at": None,
                "symbol": "NVDA",
                "interval": "1m",
                "window_start": "2026-01-02T20:30:00Z",
                "window_end": "2026-01-02T20:31:00Z",
                "open": "10.1",
                "high": "11.2",
                "low": "9.8",
                "close": "10.9",
                "volume": "100.25",
                "vwap": None,
                "trade_count": None,
            },
            (
                UUID(_EVENT_ID),
                2,
                "synthetic",
                None,
                None,
                "NVDA",
                "1m",
                datetime(2026, 1, 2, 20, 30, tzinfo=timezone.utc),
                datetime(2026, 1, 2, 20, 31, tzinfo=timezone.utc),
                Decimal("10.1"),
                Decimal("11.2"),
                Decimal("9.8"),
                Decimal("10.9"),
                Decimal("100.25"),
                None,
                None,
            ),
        ),
        (
            "trade_aggregate",
            {
                "event_type": "trade_1m",
                "schema_version": 1,
                "aggregation_id": "AAPL|2026-01-02T20:30:00Z|1 minute",
                "symbol": "AAPL",
                "window_start": "2026-01-02T20:30:00Z",
                "window_end": "2026-01-02T20:31:00Z",
                "trade_count": 2,
                "total_volume": "3.5",
                "vwap": "10.1234567890",
                "min_price": "9.5",
                "max_price": "11.0",
                "avg_price": "10.0",
            },
            (
                "trade_1m",
                1,
                "AAPL|2026-01-02T20:30:00Z|1 minute",
                "AAPL",
                datetime(2026, 1, 2, 20, 30, tzinfo=timezone.utc),
                datetime(2026, 1, 2, 20, 31, tzinfo=timezone.utc),
                2,
                Decimal("3.5"),
                Decimal("10.1234567890"),
                Decimal("9.5"),
                Decimal("11.0"),
                Decimal("10.0"),
            ),
        ),
    ],
)
def test_maps_each_dataset_to_clickhouse_types_and_order(
    dataset: str,
    event: dict[str, object],
    expected: tuple[object, ...],
) -> None:
    assert map_event_to_clickhouse_row(cast(Any, dataset), event) == expected


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("event_time", "2026-01-02T20:30:10", "must include a timezone"),
        ("price", "NaN", "must be finite"),
    ],
)
def test_trade_mapping_rejects_invalid_timestamp_or_decimal(
    field: str,
    value: str,
    message: str,
) -> None:
    event = {
        "event_id": _EVENT_ID,
        "event_type": "trade",
        "schema_version": 2,
        "source": "synthetic",
        "provider_feed": None,
        "event_time": "2026-01-02T20:30:10Z",
        "received_at": None,
        "symbol": "AAPL",
        "trade_id": "trade-1",
        "price": "10",
        "quantity": "1",
        "exchange": "D",
        "currency": None,
        "conditions": [],
        "tape": None,
    }
    event[field] = value

    with pytest.raises(ValueError, match=message):
        map_event_to_clickhouse_row("trade", event)


class _Batch:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows

    def select(self, column: str) -> "_Batch":
        assert column == "event"
        return self

    def toLocalIterator(self):
        return iter(self.rows)


class _WriteStream:
    def __init__(self) -> None:
        self.options: dict[str, str] = {}
        self.callback: Callable[..., object] | None = None

    def foreachBatch(self, callback):
        self.callback = callback
        return self

    def queryName(self, name: str):
        self.query_name = name
        return self

    def option(self, name: str, value: str):
        self.options[name] = value
        return self

    def trigger(self, **options: str):
        self.trigger_options = options
        return self

    def start(self):
        return self


class _Events:
    isStreaming = True
    columns = ["event"]

    def __init__(self) -> None:
        self.writeStream = _WriteStream()


class _ClickHouseClient:
    def __init__(self, _settings: ClickHouseSettings) -> None:
        self.inserts: list[tuple[str, list[tuple[object, ...]], tuple[str, ...]]] = []
        self.closed = False

    def insert(self, table, rows, columns) -> None:
        self.inserts.append((table, rows, tuple(columns)))

    def close(self) -> None:
        self.closed = True


def _trade_event(event_id: str) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_type": "trade",
        "schema_version": 2,
        "source": "synthetic",
        "provider_feed": None,
        "event_time": "2026-01-02T20:30:10Z",
        "received_at": None,
        "symbol": "AAPL",
        "trade_id": event_id,
        "price": "10.25",
        "quantity": "2",
        "exchange": "D",
        "currency": None,
        "conditions": [],
        "tape": None,
    }


def test_clickhouse_stream_uses_chunked_inserts_and_own_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _ClickHouseClient(ClickHouseSettings(password="test-password"))
    monkeypatch.setattr(clickhouse_sink, "ClickHouseClient", lambda _settings: client)
    events = _Events()
    spark_settings = SparkSettings(checkpoint_dir=Path("/tmp/checkpoints"))
    clickhouse_settings = ClickHouseSettings(
        password="test-password",
        insert_batch_size=2,
    )

    query = write_clickhouse_stream(
        cast(Any, events),
        spark_settings,
        clickhouse_settings,
        dataset="trade",
        query_name="clickhouse-trades",
    )

    assert events.writeStream.callback is not None
    events.writeStream.callback(
        _Batch(
            [
                {"event": _trade_event("123e4567-e89b-12d3-a456-426614174000")},
                {"event": _trade_event("123e4567-e89b-12d3-a456-426614174001")},
                {"event": _trade_event("123e4567-e89b-12d3-a456-426614174002")},
            ]
        ),
        7,
    )

    assert query is events.writeStream
    assert events.writeStream.query_name == "clickhouse-trades"
    assert events.writeStream.options == {
        "checkpointLocation": "/tmp/checkpoints/clickhouse/clickhouse-trades"
    }
    assert [len(insert[1]) for insert in client.inserts] == [2, 1]
    assert all(insert[0] == "market_trades" for insert in client.inserts)
    assert client.closed


def test_empty_clickhouse_microbatch_does_not_open_a_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = _Events()
    monkeypatch.setattr(
        clickhouse_sink,
        "ClickHouseClient",
        lambda _settings: pytest.fail("empty batch must not connect"),
    )
    query = write_clickhouse_stream(
        cast(Any, events),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
        dataset="trade",
        query_name="clickhouse-trades",
    )

    assert events.writeStream.callback is not None
    events.writeStream.callback(_Batch([]), 0)

    assert query is events.writeStream


def test_clickhouse_insert_failure_propagates_from_microbatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FailedClient(_ClickHouseClient):
        def insert(self, table, rows, columns) -> None:
            raise RuntimeError("ClickHouse insert failed")

    client = FailedClient(ClickHouseSettings(password="test-password"))
    monkeypatch.setattr(clickhouse_sink, "ClickHouseClient", lambda _settings: client)
    events = _Events()
    query = write_clickhouse_stream(
        cast(Any, events),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
        dataset="trade",
        query_name="clickhouse-trades",
    )

    with pytest.raises(RuntimeError, match="ClickHouse insert failed"):
        assert events.writeStream.callback is not None
        events.writeStream.callback(_Batch([{"event": _trade_event(_EVENT_ID)}]), 1)

    assert query is events.writeStream
    assert client.closed


def test_clickhouse_sink_preserves_duplicate_event_rows_for_query_reconciliation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _ClickHouseClient(ClickHouseSettings(password="test-password"))
    monkeypatch.setattr(clickhouse_sink, "ClickHouseClient", lambda _settings: client)
    events = _Events()
    query = write_clickhouse_stream(
        cast(Any, events),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
        dataset="trade",
        query_name="clickhouse-trades",
    )
    duplicate = _trade_event(_EVENT_ID)

    assert events.writeStream.callback is not None
    events.writeStream.callback(
        _Batch([{"event": duplicate}, {"event": duplicate}]),
        3,
    )

    inserted_rows = client.inserts[0][1]
    assert len(inserted_rows) == 2
    assert inserted_rows[0][0] == inserted_rows[1][0] == UUID(_EVENT_ID)
    assert query is events.writeStream
    assert client.closed


def test_spark_foreach_batch_stream_inserts_file_source_rows(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql.types import StructField, StructType

    from stock_market_platform.spark.schemas import market_event_schema

    client = _ClickHouseClient(ClickHouseSettings(password="test-password"))
    monkeypatch.setattr(clickhouse_sink, "ClickHouseClient", lambda _settings: client)
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    spark = (
        pyspark.sql.SparkSession.builder.master("local[1]")
        .appName("clickhouse-sink-unit-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    query = None
    try:
        events = spark.readStream.schema(
            StructType(
                [
                    StructField(
                        "event",
                        market_event_schema("trade"),
                        nullable=True,
                    )
                ]
            )
        ).json(str(input_dir))
        query = write_clickhouse_stream(
            events,
            SparkSettings(
                checkpoint_dir=tmp_path / "checkpoints",
                trigger_interval="1 second",
            ),
            ClickHouseSettings(password="test-password"),
            dataset="trade",
            query_name="clickhouse-trades",
        )
        (input_dir / "batch.json").write_text(
            json.dumps({"event": _trade_event(_EVENT_ID)}) + "\n",
            encoding="utf-8",
        )
        query.processAllAvailable()
    finally:
        if query is not None:
            query.stop()
        spark.stop()

    assert len(client.inserts) == 1
    assert client.inserts[0][0] == "market_trades"
    assert client.inserts[0][1][0][0] == UUID(_EVENT_ID)
