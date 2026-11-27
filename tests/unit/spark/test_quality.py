import base64
import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from stock_market_platform.spark.quality import (
    serialize_dead_letters_for_kafka,
    validate_market_events,
)
from stock_market_platform.spark.schemas import MarketEventType, market_event_schema


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.Builder().master("local[1]")
        .appName("spark-quality-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def _parsed_events(
    spark: SparkSession, event_type: MarketEventType, payloads: list[bytes]
):
    topic = f"market.{event_type}s"
    source = spark.range(len(payloads)).select(
        F.lit(b"AAPL").cast("binary").alias("key"),
        F.array(*(F.lit(payload) for payload in payloads))[F.col("id")]
        .cast("binary")
        .alias("value"),
        F.lit(topic).alias("source_topic"),
        F.lit(1).cast("integer").alias("source_partition"),
        F.col("id").cast("long").alias("source_offset"),
    )
    parsed = source.withColumn(
        "_parsed_event",
        F.from_json(
            F.col("value").cast("string"),
            market_event_schema(event_type),
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    )
    return parsed.select(
        "key",
        "value",
        F.col("_parsed_event").alias("event"),
        F.col("_parsed_event._corrupt_record").alias("parse_error"),
        (
            F.col("_parsed_event").isNull()
            | F.col("_parsed_event._corrupt_record").isNotNull()
        ).alias("is_malformed"),
        "source_topic",
        "source_partition",
        "source_offset",
    )


def _trade(**overrides: object) -> bytes:
    event: dict[str, object] = {
        "event_id": "72939749-9cea-42dc-a888-7e7c907a54d8",
        "event_type": "trade",
        "schema_version": 2,
        "source": "synthetic",
        "event_time": "2026-01-02T15:30:00Z",
        "symbol": "AAPL",
        "trade_id": "trade-1",
        "price": "12.50",
        "quantity": "10",
        "exchange": "D",
    }
    event.update(overrides)
    return json.dumps(event).encode()


def test_trade_validation_splits_records_and_reports_all_errors(spark) -> None:
    missing_trade_id = json.loads(_trade())
    del missing_trade_id["trade_id"]
    valid, invalid = validate_market_events(
        _parsed_events(
            spark,
            "trade",
            [
                _trade(),
                _trade(price="-1", quantity="NaN", extra_field="not allowed"),
                json.dumps(missing_trade_id).encode(),
            ],
        ),
        "trade",
    )

    assert [row.event.trade_id for row in valid.collect()] == ["trade-1"]
    rejected = sorted(invalid.collect(), key=lambda row: row.source_offset)
    assert len(rejected) == 2
    assert rejected[0].error_category == "validation_error"
    assert "price must be finite and positive" in rejected[0].validation_errors
    assert "quantity must be finite and positive" in rejected[0].validation_errors
    assert (
        "payload contains fields outside the event schema"
        in rejected[0].validation_errors
    )
    assert "trade_id is required" in rejected[1].validation_errors


def test_quote_validation_rejects_crossed_market(spark) -> None:
    quote = {
        "event_id": "3fc81554-9ca4-46da-8d70-ec5ca9ef4f76",
        "event_type": "quote",
        "schema_version": 2,
        "source": "alpaca",
        "event_time": "2026-01-02T15:30:00Z",
        "symbol": "AAPL",
        "bid_price": "10.02",
        "ask_price": "10.01",
        "bid_size": "2",
        "ask_size": "3",
        "bid_exchange": "D",
        "ask_exchange": "Q",
    }
    _, invalid = validate_market_events(
        _parsed_events(spark, "quote", [json.dumps(quote).encode()]), "quote"
    )

    rejected = invalid.first()
    assert rejected is not None
    assert rejected.error_category == "validation_error"
    assert "bid_price must not exceed ask_price" in rejected.validation_errors


def test_bar_validation_checks_ohlc_and_window(spark) -> None:
    bar = {
        "event_id": "a11b2233-e909-40b3-a765-7ef06194dd05",
        "event_type": "bar",
        "schema_version": 2,
        "source": "synthetic",
        "event_time": "2026-01-02T15:31:00Z",
        "symbol": "AAPL",
        "interval": "1m",
        "window_start": "2026-01-02T15:32:00Z",
        "window_end": "2026-01-02T15:31:00Z",
        "open": "15",
        "high": "14",
        "low": "10",
        "close": "12",
        "volume": "-1",
    }
    _, invalid = validate_market_events(
        _parsed_events(spark, "bar", [json.dumps(bar).encode()]), "bar"
    )

    rejected = invalid.first()
    assert rejected is not None
    errors = rejected.validation_errors
    assert "volume must be finite and nonnegative" in errors
    assert "open must be within the high/low range" in errors
    assert "window_end must be later than window_start" in errors


def test_malformed_and_unsupported_schema_records_are_classified(spark) -> None:
    _, invalid = validate_market_events(
        _parsed_events(spark, "trade", [b"{", _trade(schema_version=1)]),
        "trade",
    )

    rejected = sorted(invalid.collect(), key=lambda row: row.source_offset)
    assert [row.error_category for row in rejected] == [
        "malformed_json",
        "unsupported_schema_version",
    ]


def test_dead_letter_serialization_preserves_original_bytes_and_lineage(spark) -> None:
    original = _trade(price="0")
    _, invalid = validate_market_events(
        _parsed_events(spark, "trade", [original]), "trade"
    )
    record = serialize_dead_letters_for_kafka(invalid).first()
    assert record is not None
    payload = json.loads(record.value)

    assert record.key == b"AAPL"
    assert base64.b64decode(payload["original_payload"]) == original
    assert payload["source_topic"] == "market.trades"
    assert payload["source_partition"] == 1
    assert payload["source_offset"] == 0
    assert payload["event_type"] == "dead_letter"
    assert payload["error_category"] == "validation_error"
    assert "price must be finite and positive" in payload["validation_errors"]
