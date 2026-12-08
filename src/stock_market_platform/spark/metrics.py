"""Structured Streaming event-time metrics."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING
from uuid import UUID

from stock_market_platform.observability import (
    SPARK_BATCH_DURATION,
    SPARK_DUPLICATE_PER_BATCH,
    SPARK_INPUT_PER_BATCH,
    SPARK_INPUT_RECORDS,
    SPARK_INVALID_PER_BATCH,
    SPARK_LATE_PER_BATCH,
    SPARK_PROCESSED_PER_BATCH,
    SPARK_PROCESSING_LATENCY,
    SPARK_QUERY_FAILURES,
    SPARK_QUERY_LAST_PROGRESS,
    SPARK_QUERY_STATUS,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming.listener import (
        QueryProgressEvent,
        QueryStartedEvent,
        QueryTerminatedEvent,
        StreamingQueryProgress,
    )

logger = logging.getLogger(__name__)


def observe_record_count(events: DataFrame, metric_name: str) -> DataFrame:
    """Attach an exact per-microbatch row count to Spark progress information."""
    from pyspark.sql import functions as F

    return events.observe(metric_name, F.count(F.lit(1)).alias("record_count"))


def dropped_late_rows(progress: StreamingQueryProgress) -> int:
    """Return the number of rows Spark dropped behind a watermark in one batch."""
    return sum(
        operator.numRowsDroppedByWatermark for operator in progress.stateOperators
    )


def _observed_record_count(
    progress: StreamingQueryProgress, metric_name: str
) -> int | None:
    observed = progress.observedMetrics.get(metric_name)
    if observed is None:
        return None
    if hasattr(observed, "asDict"):
        observed = observed.asDict()
    if not isinstance(observed, Mapping):
        return None
    value = observed.get("record_count")
    return int(value) if value is not None else None


def _is_kafka_error(error: object) -> bool:
    message = str(error).lower()
    return "kafka" in message or "broker" in message


def register_event_time_metrics(spark: SparkSession) -> None:
    """Log structured query lifecycle and per-batch streaming metrics."""
    from pyspark.sql.streaming.listener import StreamingQueryListener

    query_names: dict[UUID, str] = {}

    class StreamingMetricsListener(StreamingQueryListener):
        def onQueryStarted(self, event: QueryStartedEvent) -> None:
            query_name = event.name or str(event.id)
            query_names[event.runId] = query_name
            SPARK_QUERY_STATUS.labels(query_name).set(1)
            logger.info(
                "Spark streaming query started",
                extra={
                    "query_name": query_name,
                    "query_id": str(event.id),
                    "query_run_id": str(event.runId),
                },
            )

        def onQueryProgress(self, event: QueryProgressEvent) -> None:
            progress = event.progress
            late_rows = dropped_late_rows(progress)
            valid_records = _observed_record_count(
                progress, f"{progress.name}.valid"
            )
            processed_records = _observed_record_count(
                progress, f"{progress.name}.processed"
            )
            invalid_records = _observed_record_count(
                progress, f"{progress.name}.invalid"
            )
            duplicate_records = None
            if valid_records is not None and processed_records is not None:
                duplicate_records = max(
                    0, valid_records - processed_records - late_rows
                )
            durations = progress.durationMs
            input_records = int(getattr(progress, "numInputRows", 0))
            processed_records = (
                processed_records
                if processed_records is not None
                else input_records
            )
            SPARK_INPUT_RECORDS.labels(progress.name).inc(input_records)
            SPARK_INPUT_PER_BATCH.labels(progress.name).set(input_records)
            SPARK_PROCESSED_PER_BATCH.labels(progress.name).set(processed_records)
            SPARK_INVALID_PER_BATCH.labels(progress.name).set(
                invalid_records or 0
            )
            SPARK_DUPLICATE_PER_BATCH.labels(progress.name).set(
                duplicate_records or 0
            )
            SPARK_LATE_PER_BATCH.labels(progress.name).set(late_rows)
            SPARK_BATCH_DURATION.labels(progress.name).set(
                (durations.get("triggerExecution") or 0) / 1000
            )
            SPARK_PROCESSING_LATENCY.labels(progress.name).set(
                (durations.get("addBatch") or 0) / 1000
            )
            SPARK_QUERY_LAST_PROGRESS.labels(progress.name).set(
                time.time()
            )
            logger.info(
                "Spark streaming batch processed",
                extra={
                    "query_name": progress.name,
                    "batch_id": progress.batchId,
                    "query_status": "active",
                    "input_records_per_second": progress.inputRowsPerSecond,
                    "processed_records_per_second": progress.processedRowsPerSecond,
                    "invalid_records": invalid_records,
                    "duplicate_records": duplicate_records,
                    "watermark": progress.eventTime.get("watermark"),
                    "late_records": late_rows,
                    "late_rows_dropped": late_rows,
                    "batch_duration_ms": durations.get("triggerExecution"),
                    "processing_latency_ms": durations.get("addBatch"),
                    "kafka_publish_errors": 0,
                },
            )

        def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
            query_name = query_names.pop(event.runId, str(event.id))
            SPARK_QUERY_STATUS.labels(query_name).set(0)
            error = event.exception
            if error is None:
                logger.info(
                    "Spark streaming query terminated",
                    extra={
                        "query_name": query_name,
                        "query_id": str(event.id),
                        "query_run_id": str(event.runId),
                        "query_status": "stopped",
                    },
                )
                return

            kafka_error = _is_kafka_error(error)
            SPARK_QUERY_FAILURES.labels(query_name).inc()
            logger.error(
                "Spark streaming query terminated with an error",
                extra={
                    "query_name": query_name,
                    "query_id": str(event.id),
                    "query_run_id": str(event.runId),
                    "query_status": "failed",
                    "error": str(error),
                    "processing_errors": int(not kafka_error),
                    "kafka_publish_errors": int(kafka_error),
                },
            )

    spark.streams.addListener(StreamingMetricsListener())
