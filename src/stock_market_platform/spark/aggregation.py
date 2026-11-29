"""Watermark-bounded one-minute trade aggregations."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.sinks import (
    serialize_events_for_kafka,
    write_kafka_stream,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.streaming.query import StreamingQuery

TRADE_AGGREGATION_TOPIC = "market.analytics.trade_1m"
TRADE_AGGREGATION_QUERY = "trade-1m-aggregation"
_TRADE_WINDOW_DURATION = "1 minute"
_DECIMAL_PRECISION = 18
_DECIMAL_SCALE = 10


def aggregate_trades(trades: DataFrame) -> DataFrame:
    """Aggregate watermarked, valid, deduplicated trades into UTC one-minute windows."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, StructType, TimestampType

    if not trades.isStreaming:
        raise ValueError("Trade aggregation requires a streaming DataFrame")
    if "event" not in trades.columns:
        raise ValueError("Trade aggregation requires an event struct column")
    if "_dedup_event_time" not in trades.columns:
        raise ValueError(
            "Trade aggregation requires the event-time watermark from deduplication"
        )

    event_schema = trades.schema["event"].dataType
    if not isinstance(event_schema, StructType):
        raise ValueError("Trade event column must be a struct")
    if not isinstance(trades.schema["_dedup_event_time"].dataType, TimestampType):
        raise ValueError("Trade event-time watermark column must be a timestamp")
    required_fields = {"event_time", "symbol", "price", "quantity"}
    missing_fields = required_fields - set(event_schema.fieldNames())
    if missing_fields:
        raise ValueError(
            "Trade event struct is missing aggregation fields: "
            + ", ".join(sorted(missing_fields))
        )

    decimal_type = DecimalType(_DECIMAL_PRECISION, _DECIMAL_SCALE)
    price = F.col("event.price").cast(decimal_type)
    quantity = F.col("event.quantity").cast(decimal_type)
    symbol = F.upper(F.trim(F.col("event.symbol")))

    invalid = (
        F.col("_dedup_event_time").isNull()
        | price.isNull()
        | quantity.isNull()
        | symbol.isNull()
        | (F.length(symbol) == 0)
    )
    prepared = (
        trades.withColumn(
            "_aggregation_price",
            F.when(
                invalid,
                F.raise_error(
                    F.lit("Trade aggregation received an invalid event time or value")
                ),
            ).otherwise(price),
        )
        .withColumn("_aggregation_quantity", quantity)
        .withColumn("_aggregation_symbol", symbol)
    )

    windowed = prepared.groupBy(
        F.window("_dedup_event_time", _TRADE_WINDOW_DURATION),
        F.col("_aggregation_symbol"),
    )
    totals = windowed.agg(
        F.count(F.lit(1)).cast("long").alias("trade_count"),
        F.sum("_aggregation_quantity").alias("total_volume"),
        F.sum(F.col("_aggregation_price") * F.col("_aggregation_quantity")).alias(
            "_notional"
        ),
        F.min("_aggregation_price").alias("min_price"),
        F.max("_aggregation_price").alias("max_price"),
        F.avg("_aggregation_price").alias("_avg_price"),
    )

    window_start = F.date_format(F.col("window.start"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    window_end = F.date_format(F.col("window.end"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    vwap = F.when(
        F.col("total_volume") != 0,
        F.round(F.col("_notional") / F.col("total_volume"), _DECIMAL_SCALE),
    )
    event = F.struct(
        F.lit("trade_1m").alias("event_type"),
        F.lit(1).cast("integer").alias("schema_version"),
        F.concat_ws(
            "|",
            F.col("_aggregation_symbol"),
            window_start,
            F.lit(_TRADE_WINDOW_DURATION),
        ).alias("aggregation_id"),
        F.col("_aggregation_symbol").alias("symbol"),
        window_start.alias("window_start"),
        window_end.alias("window_end"),
        F.col("trade_count").alias("trade_count"),
        F.col("total_volume").cast("string").alias("total_volume"),
        vwap.cast("string").alias("vwap"),
        F.col("min_price").cast("string").alias("min_price"),
        F.col("max_price").cast("string").alias("max_price"),
        F.round(F.col("_avg_price"), _DECIMAL_SCALE).cast("string").alias("avg_price"),
    )
    return totals.select(
        event.alias("event"), F.col("_aggregation_symbol").alias("symbol")
    )


def write_trade_aggregation_stream(
    trades: DataFrame,
    settings: SparkSettings,
) -> StreamingQuery:
    """Publish finalized one-minute trade aggregates to their Kafka topic."""
    aggregations = aggregate_trades(trades)
    return write_kafka_stream(
        serialize_events_for_kafka(
            aggregations,
            event_column="event",
            symbol_column="symbol",
            ignore_null_fields=False,
        ),
        settings,
        topic=TRADE_AGGREGATION_TOPIC,
        query_name=TRADE_AGGREGATION_QUERY,
    )
