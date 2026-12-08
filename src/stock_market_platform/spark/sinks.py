"""Reusable Kafka Structured Streaming sink helpers."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.streaming.query import StreamingQuery

_QUERY_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def serialize_events_for_kafka(
    events: DataFrame,
    *,
    event_column: str = "event",
    symbol_column: str = "symbol",
    ignore_null_fields: bool = True,
) -> DataFrame:
    """Serialize event structs as UTF-8 JSON with a normalized symbol key."""
    from pyspark.sql import functions as F

    if event_column not in events.columns:
        raise ValueError(f"Missing event column: {event_column!r}")
    if symbol_column not in events.columns:
        raise ValueError(f"Missing symbol column: {symbol_column!r}")

    fields = [
        F.encode(F.upper(F.trim(F.col(symbol_column))), "UTF-8").alias("key"),
        F.encode(
            F.to_json(
                F.col(event_column),
                options={
                    "ignoreNullFields": str(ignore_null_fields).lower(),
                    "timeZone": "UTC",
                },
            ),
            "UTF-8",
        ).alias("value"),
    ]
    lineage_columns = {"source_topic", "source_partition", "source_offset"}
    present_lineage_columns = lineage_columns.intersection(events.columns)
    if present_lineage_columns and present_lineage_columns != lineage_columns:
        raise ValueError("Kafka lineage requires topic, partition, and offset columns")

    if present_lineage_columns:
        metadata_headers = F.array(
            F.struct(
                F.lit("processed_at").alias("key"),
                F.encode(
                    F.date_format(
                        F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
                    ),
                    "UTF-8",
                ).alias("value"),
            ),
            *(
                F.struct(
                    F.lit(header_name).alias("key"),
                    F.encode(F.col(column_name).cast("string"), "UTF-8").alias(
                        "value"
                    ),
                )
                for header_name, column_name in (
                    ("source_topic", "source_topic"),
                    ("source_partition", "source_partition"),
                    ("source_offset", "source_offset"),
                )
            ),
        )
        if "headers" in events.columns:
            metadata_headers = F.when(
                F.col("headers").isNull(), metadata_headers
            ).otherwise(F.concat(F.col("headers"), metadata_headers))
        fields.append(metadata_headers.alias("headers"))
    elif "headers" in events.columns:
        fields.append(F.col("headers"))
    return events.select(*fields)


def kafka_checkpoint_location(settings: SparkSettings, query_name: str) -> str:
    if not _QUERY_NAME_PATTERN.fullmatch(query_name) or query_name in {".", ".."}:
        raise ValueError("Query name must be a safe path component")
    return str(settings.checkpoint_dir / "kafka" / query_name)


def write_kafka_stream(
    records: DataFrame,
    settings: SparkSettings,
    *,
    topic: str,
    query_name: str,
) -> StreamingQuery:
    """Start a Kafka sink with its own durable checkpoint and configured trigger."""
    if not topic or topic.strip() != topic:
        raise ValueError("Kafka output topic must be a non-empty trimmed name")
    missing_columns = {"key", "value"} - set(records.columns)
    if missing_columns:
        raise ValueError(
            "Kafka sink records must contain key and value columns; missing "
            + ", ".join(sorted(missing_columns))
        )

    return (
        records.writeStream.format("kafka")
        .queryName(query_name)
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("topic", topic)
        .option("checkpointLocation", kafka_checkpoint_location(settings, query_name))
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )
