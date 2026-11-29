"""Kafka Structured Streaming sources for canonical market topics."""

from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.schemas import MarketEventType, market_event_schema

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

TOPIC_EVENT_TYPES: dict[str, MarketEventType] = {
    "market.trades": "trade",
    "market.quotes": "quote",
    "market.bars": "bar",
}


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
