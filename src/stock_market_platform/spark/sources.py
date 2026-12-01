"""Kafka Structured Streaming sources for market event topics."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.schemas import (
    MarketEventType,
    market_event_schema,
    trade_aggregation_schema,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType

TOPIC_EVENT_TYPES: dict[str, MarketEventType] = {
    "market.trades": "trade",
    "market.quotes": "quote",
    "market.bars": "bar",
}
_PROCESSED_TOPICS: dict[MarketEventType, str] = {
    "trade": "market.processed.trades",
    "quote": "market.processed.quotes",
    "bar": "market.processed.bars",
}


def _read_event_topic(
    spark: SparkSession,
    settings: SparkSettings,
    topic: str,
    schema: StructType,
) -> DataFrame:
    from pyspark.sql import functions as F

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", settings.kafka_starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )
    return source.select(
        F.from_json(F.col("value").cast("string"), schema).alias("event")
    )


def read_processed_market_topic(
    spark: SparkSession,
    settings: SparkSettings,
    event_type: MarketEventType,
) -> DataFrame:
    """Read processed canonical events for persistence without reprocessing them."""
    topic = _PROCESSED_TOPICS[event_type]
    return _read_event_topic(
        spark, settings, topic, market_event_schema(event_type)
    )


def read_trade_aggregation_topic(
    spark: SparkSession,
    settings: SparkSettings,
    topic: str = "market.analytics.trade_1m",
) -> DataFrame:
    """Read finalized one-minute aggregates from their existing Kafka topic."""
    return _read_event_topic(
        spark,
        settings,
        topic,
        trade_aggregation_schema(),
    )


def read_market_topic(
    spark: SparkSession,
    settings: SparkSettings,
    topic: str,
) -> DataFrame:
    """Read one canonical Kafka topic and retain raw data and source metadata."""
    event_type = TOPIC_EVENT_TYPES.get(topic)
    if event_type is None:
        raise ValueError(f"Unsupported market input topic: {topic!r}")

    from pyspark.sql import functions as F

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", settings.kafka_starting_offsets)
        .option("includeHeaders", "true")
        .option("failOnDataLoss", "true")
        .load()
    )
    parsed = source.withColumn(
        "_parsed_event",
        F.from_json(
            F.col("value").cast("string"),
            market_event_schema(event_type),
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
            },
        ),
    )
    return parsed.select(
        F.col("key"),
        F.col("key").cast("string").alias("symbol_key"),
        F.col("_parsed_event.symbol").alias("symbol"),
        F.col("value"),
        F.col("_parsed_event").alias("event"),
        F.col("_parsed_event._corrupt_record").alias("parse_error"),
        (
            F.col("_parsed_event").isNull()
            | F.col("_parsed_event._corrupt_record").isNotNull()
        ).alias("is_malformed"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("headers"),
    )
