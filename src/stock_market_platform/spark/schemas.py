"""Explicit schemas for canonical market-event JSON read from Kafka."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

MarketEventType = Literal["trade", "quote", "bar"]


def market_event_schema(event_type: MarketEventType) -> StructType:
    from pyspark.sql.types import (
        ArrayType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    fields = [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("schema_version", IntegerType(), True),
        StructField("source", StringType(), True),
        StructField("provider_feed", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("received_at", StringType(), True),
        StructField("symbol", StringType(), True),
    ]

    if event_type == "trade":
        fields.extend(
            [
                StructField("trade_id", StringType(), True),
                StructField("price", StringType(), True),
                StructField("quantity", StringType(), True),
                StructField("exchange", StringType(), True),
                StructField("currency", StringType(), True),
                StructField("conditions", ArrayType(StringType()), True),
                StructField("tape", StringType(), True),
            ]
        )
    elif event_type == "quote":
        fields.extend(
            [
                StructField("bid_price", StringType(), True),
                StructField("ask_price", StringType(), True),
                StructField("bid_size", StringType(), True),
                StructField("ask_size", StringType(), True),
                StructField("bid_exchange", StringType(), True),
                StructField("ask_exchange", StringType(), True),
                StructField("currency", StringType(), True),
                StructField("conditions", ArrayType(StringType()), True),
                StructField("tape", StringType(), True),
            ]
        )
    elif event_type == "bar":
        fields.extend(
            [
                StructField("interval", StringType(), True),
                StructField("window_start", StringType(), True),
                StructField("window_end", StringType(), True),
                StructField("open", StringType(), True),
                StructField("high", StringType(), True),
                StructField("low", StringType(), True),
                StructField("close", StringType(), True),
                StructField("volume", StringType(), True),
                StructField("vwap", StringType(), True),
                StructField("trade_count", LongType(), True),
            ]
        )
    else:
        raise ValueError(f"Unsupported market event type: {event_type!r}")

    fields.append(StructField("_corrupt_record", StringType(), True))
    return StructType(fields)


def trade_aggregation_schema() -> StructType:
    """Return the stable JSON schema for finalized one-minute trade aggregates."""
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("event_type", StringType(), False),
            StructField("schema_version", IntegerType(), False),
            StructField("aggregation_id", StringType(), False),
            StructField("symbol", StringType(), False),
            StructField("window_start", StringType(), False),
            StructField("window_end", StringType(), False),
            StructField("trade_count", LongType(), False),
            StructField("total_volume", StringType(), False),
            StructField("vwap", StringType(), True),
            StructField("min_price", StringType(), False),
            StructField("max_price", StringType(), False),
            StructField("avg_price", StringType(), False),
        ]
    )
