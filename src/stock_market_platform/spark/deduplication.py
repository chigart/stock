"""Watermark-bounded deduplication for canonical market-event streams."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.schemas import MarketEventType

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame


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


def _event_field(name: str) -> Column:
    from pyspark.sql import functions as F

    return F.col(f"event.{name}")


def _deduplication_columns(event_type: MarketEventType) -> list[str]:
    shared = ["_dedup_source", "_dedup_provider_feed", "_dedup_symbol"]
    if event_type == "trade":
        return [*shared, "_dedup_trade_id"]
    if event_type == "quote":
        return [
            *shared,
            "_dedup_event_time",
            "_dedup_bid_price",
            "_dedup_ask_price",
            "_dedup_bid_size",
            "_dedup_ask_size",
            "_dedup_bid_exchange",
            "_dedup_ask_exchange",
            "_dedup_conditions",
            "_dedup_tape",
        ]
    if event_type == "bar":
        return [*shared, "_dedup_interval", "_dedup_window_start"]
    raise ValueError(f"Unsupported market event type: {event_type!r}")


def deduplicate_market_events(
    events: DataFrame,
    event_type: MarketEventType,
    settings: SparkSettings,
    *,
    preserve_event_time: bool = False,
) -> DataFrame:
    """Deduplicate events with watermark-bounded state.

    Retain the parsed watermark column when downstream window aggregation needs
    to reuse it in the same streaming query.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    if event_type not in _EVENT_FIELDS:
        raise ValueError(f"Unsupported market event type: {event_type!r}")
    if "event" not in events.columns:
        raise ValueError("Market deduplication requires an event struct column")

    event_schema = events.schema["event"].dataType
    if not isinstance(event_schema, StructType):
        raise ValueError("Market event column must be a struct")
    event_fields = set(event_schema.fieldNames())
    missing_fields = _EVENT_FIELDS[event_type] - event_fields
    if missing_fields:
        raise ValueError(
            "Market event struct is missing deduplication fields: "
            + ", ".join(sorted(missing_fields))
        )

    keyed = events.withColumn(
        "_dedup_event_time", F.try_to_timestamp(_event_field("event_time"))
    )
    for column, field in (
        ("_dedup_source", "source"),
        ("_dedup_provider_feed", "provider_feed"),
        ("_dedup_symbol", "symbol"),
    ):
        keyed = keyed.withColumn(column, _event_field(field))

    if event_type == "trade":
        keyed = keyed.withColumn("_dedup_trade_id", _event_field("trade_id"))
    elif event_type == "quote":
        for field in (
            "bid_price",
            "ask_price",
            "bid_size",
            "ask_size",
            "bid_exchange",
            "ask_exchange",
            "tape",
        ):
            keyed = keyed.withColumn(f"_dedup_{field}", _event_field(field))
        keyed = keyed.withColumn(
            "_dedup_conditions", F.to_json(_event_field("conditions"))
        )
    else:
        keyed = (
            keyed.withColumn("_dedup_interval", _event_field("interval"))
            .withColumn(
                "_dedup_window_start",
                F.try_to_timestamp(_event_field("window_start")),
            )
        )

    deduplication_columns = _deduplication_columns(event_type)
    temporary_columns = list(
        dict.fromkeys(("_dedup_event_time", *deduplication_columns))
    )
    if preserve_event_time:
        temporary_columns.remove("_dedup_event_time")
    return (
        keyed.withWatermark("_dedup_event_time", settings.watermark_delay)
        .dropDuplicatesWithinWatermark(deduplication_columns)
        .drop(*temporary_columns)
    )
