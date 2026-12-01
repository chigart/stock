"""Bounded ClickHouse sinks for existing processed Kafka streams."""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator, Mapping
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from itertools import islice
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import ClickHouseSettings, SparkSettings

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row
    from pyspark.sql.streaming.query import StreamingQuery

ClickHouseDataset = Literal["trade", "quote", "bar", "trade_aggregate"]

_DATASET_TABLES: dict[ClickHouseDataset, str] = {
    "trade": "market_trades",
    "quote": "market_quotes",
    "bar": "market_bars",
    "trade_aggregate": "trade_aggregates_1m",
}
_DATASET_COLUMNS: dict[ClickHouseDataset, tuple[str, ...]] = {
    "trade": (
        "event_id",
        "schema_version",
        "source",
        "provider_feed",
        "event_time",
        "received_at",
        "symbol",
        "trade_id",
        "price",
        "quantity",
        "exchange",
        "currency",
        "conditions",
        "tape",
    ),
    "quote": (
        "event_id",
        "schema_version",
        "source",
        "provider_feed",
        "event_time",
        "received_at",
        "symbol",
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "bid_exchange",
        "ask_exchange",
        "currency",
        "conditions",
        "tape",
    ),
    "bar": (
        "event_id",
        "schema_version",
        "source",
        "provider_feed",
        "received_at",
        "symbol",
        "interval",
        "window_start",
        "window_end",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "trade_count",
    ),
    "trade_aggregate": (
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
    ),
}
_DECIMAL_COLUMNS = frozenset(
    {
        "price",
        "quantity",
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "total_volume",
        "min_price",
        "max_price",
        "avg_price",
    }
)
_TIMESTAMP_COLUMNS = frozenset(
    {"event_time", "received_at", "window_start", "window_end"}
)
_NULLABLE_COLUMNS: dict[ClickHouseDataset, frozenset[str]] = {
    "trade": frozenset({"provider_feed", "received_at", "currency", "tape"}),
    "quote": frozenset({"provider_feed", "received_at", "currency", "tape"}),
    "bar": frozenset({"provider_feed", "received_at", "vwap", "trade_count"}),
    "trade_aggregate": frozenset({"vwap"}),
}
_EXPECTED_EVENT_TYPES: dict[ClickHouseDataset, str] = {
    "trade": "trade",
    "quote": "quote",
    "bar": "bar",
    "trade_aggregate": "trade_1m",
}
_EXPECTED_SCHEMA_VERSIONS: dict[ClickHouseDataset, int] = {
    "trade": 2,
    "quote": 2,
    "bar": 2,
    "trade_aggregate": 1,
}
_CHECKPOINT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
logger = logging.getLogger(__name__)


def _event_mapping(event: object) -> Mapping[str, object]:
    if not isinstance(event, Mapping):
        as_dict = getattr(event, "asDict", None)
        if callable(as_dict):
            event = as_dict(recursive=True)
    if not isinstance(event, Mapping):
        raise ValueError("ClickHouse sink received a missing or invalid event")
    return event


def _timestamp(value: object, column: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"ClickHouse field {column!r} must be a timestamp string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(
            f"ClickHouse field {column!r} has an invalid timestamp: {value!r}"
        ) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"ClickHouse field {column!r} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _decimal(value: object, column: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ValueError(
            f"ClickHouse field {column!r} has an invalid decimal: {value!r}"
        ) from error
    if not result.is_finite():
        raise ValueError(f"ClickHouse field {column!r} must be finite")
    return result


def map_event_to_clickhouse_row(
    dataset: ClickHouseDataset,
    event: object,
) -> tuple[object, ...]:
    """Convert one parsed Kafka event to values matching its ClickHouse table."""
    values = _event_mapping(event)
    if values.get("event_type") != _EXPECTED_EVENT_TYPES[dataset]:
        raise ValueError(
            f"ClickHouse {dataset} event has an unexpected event_type"
        )
    if values.get("schema_version") != _EXPECTED_SCHEMA_VERSIONS[dataset]:
        raise ValueError(
            f"ClickHouse {dataset} event has an unsupported schema_version"
        )
    columns = _DATASET_COLUMNS[dataset]
    row: list[object] = []
    for column in columns:
        if column not in values:
            raise ValueError(f"ClickHouse event is missing field {column!r}")
        value = values[column]
        if column == "conditions":
            if value is None:
                row.append([])
            elif isinstance(value, (list, tuple)):
                row.append(list(value))
            else:
                raise ValueError("ClickHouse field 'conditions' must be an array")
        elif value is None:
            if column not in _NULLABLE_COLUMNS[dataset]:
                raise ValueError(f"ClickHouse field {column!r} must not be null")
            row.append(None)
        elif column == "event_id":
            try:
                row.append(UUID(str(value)))
            except ValueError as error:
                raise ValueError("ClickHouse field 'event_id' must be a UUID") from error
        elif column in {"schema_version", "trade_count"}:
            if type(value) is not int or value < 0:
                raise ValueError(
                    f"ClickHouse field {column!r} must be a nonnegative integer"
                )
            row.append(value)
        elif column in _TIMESTAMP_COLUMNS:
            row.append(_timestamp(value, column))
        elif column in _DECIMAL_COLUMNS:
            row.append(_decimal(value, column))
        else:
            row.append(value)
    return tuple(row)


def clickhouse_checkpoint_location(
    settings: SparkSettings,
    query_name: str,
) -> str:
    """Return a checkpoint path isolated from Kafka output and other queries."""
    if (
        not _CHECKPOINT_NAME_PATTERN.fullmatch(query_name)
        or query_name in {".", ".."}
    ):
        raise ValueError("Query name must be a safe path component")
    return str(settings.checkpoint_dir / "clickhouse" / query_name)


def write_clickhouse_stream(
    events: DataFrame,
    spark_settings: SparkSettings,
    clickhouse_settings: ClickHouseSettings,
    *,
    dataset: ClickHouseDataset,
    query_name: str,
) -> StreamingQuery:
    """Persist event structs with bounded batch inserts and a dedicated checkpoint."""
    if not events.isStreaming:
        raise ValueError("ClickHouse sink requires a streaming DataFrame")
    if "event" not in events.columns:
        raise ValueError("ClickHouse sink requires an event struct column")

    table = _DATASET_TABLES[dataset]
    columns = _DATASET_COLUMNS[dataset]

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        event_rows: Iterator[Row] = iter(
            batch.select("event").toLocalIterator()
        )
        first = next(event_rows, None)
        if first is None:
            logger.debug(
                "Skipping empty ClickHouse microbatch",
                extra={"dataset": dataset, "batch_id": batch_id},
            )
            return

        client = ClickHouseClient(clickhouse_settings)
        inserted = 0
        try:
            rows = _row_chunks(event_rows, first, clickhouse_settings.insert_batch_size)
            for chunk in rows:
                client.insert(
                    table,
                    [
                        map_event_to_clickhouse_row(dataset, row["event"])
                        for row in chunk
                    ],
                    columns,
                )
                inserted += len(chunk)
        finally:
            client.close()

        logger.info(
            "ClickHouse microbatch persisted",
            extra={
                "dataset": dataset,
                "batch_id": batch_id,
                "rows": inserted,
                "table": table,
            },
        )

    return (
        events.writeStream.foreachBatch(write_batch)
        .queryName(query_name)
        .option(
            "checkpointLocation",
            clickhouse_checkpoint_location(spark_settings, query_name),
        )
        .trigger(processingTime=spark_settings.trigger_interval)
        .start()
    )


def _row_chunks(
    remaining: Iterator[Row],
    first: Row,
    batch_size: int,
) -> Iterator[list[Row]]:
    chunk = [first]
    chunk.extend(islice(remaining, batch_size - 1))
    yield chunk
    while chunk := list(islice(remaining, batch_size)):
        yield chunk
