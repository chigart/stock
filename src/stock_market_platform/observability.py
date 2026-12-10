"""Prometheus metrics shared by long-running and batch pipeline components."""

import logging
import os
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Literal, TypeVar
from urllib.error import URLError

from dotenv import dotenv_values
from prometheus_client import (
    REGISTRY,
    CollectorRegistry,
    Counter,
    Gauge,
    pushadd_to_gateway,
    start_http_server,
)

logger = logging.getLogger(__name__)
_PROJECT_ROOT = Path(__file__).resolve().parents[2]

PipelineStage = Literal[
    "historical_ingest", "raw", "bronze", "silver", "core", "marts"
]
ResultT = TypeVar("ResultT")
_QUALITY_ISSUE_TYPES = frozenset(
    {
        "row_width",
        "missing_value",
        "invalid_date",
        "invalid_number",
        "invalid_price",
        "invalid_volume",
        "missing_symbol",
        "invalid_ohlc",
        "duplicate_symbol_date",
        "missing_columns",
        "duplicate_columns",
    }
)


def _environment_value(name: str) -> str:
    env_values = {
        key: value
        for key, value in dotenv_values(_PROJECT_ROOT / ".env").items()
        if value is not None
    }
    return os.environ.get(name, env_values.get(name, "")).strip()

INGESTION_MESSAGES = Counter(
    "stock_ingestion_messages_total",
    "Ingestion messages processed by outcome.",
    ("message_type", "outcome"),
)
INGESTION_ERRORS = Counter(
    "stock_ingestion_errors_total",
    "Ingestion failures by bounded error class.",
    ("error_type",),
)
INGESTION_CONNECTION_EVENTS = Counter(
    "stock_ingestion_connection_events_total",
    "Alpaca stream disconnect and reconnect events.",
    ("event",),
)
INGESTION_EVENT_LATENCY = Gauge(
    "stock_ingestion_event_latency_seconds",
    "Latest provider event-to-receipt latency.",
)
INGESTION_LAST_EVENT = Gauge(
    "stock_ingestion_last_event_timestamp_seconds",
    "Unix timestamp of the most recently received provider event.",
)

SPARK_INPUT_RECORDS = Counter(
    "stock_spark_input_records_total",
    "Records read by Spark Structured Streaming queries.",
    ("query_name",),
)
SPARK_QUERY_STATUS = Gauge(
    "stock_spark_query_status",
    "Whether a Spark query is active (1) or failed/stopped (0).",
    ("query_name",),
)
SPARK_QUERY_FAILURES = Counter(
    "stock_spark_query_failures_total",
    "Spark Structured Streaming query failures.",
    ("query_name",),
)
SPARK_QUERY_LAST_PROGRESS = Gauge(
    "stock_spark_query_last_progress_timestamp_seconds",
    "Unix timestamp of the most recent Spark query progress event.",
    ("query_name",),
)
SPARK_INPUT_PER_BATCH = Gauge(
    "stock_spark_input_records_per_batch",
    "Records read in the most recent Spark microbatch.",
    ("query_name",),
)
SPARK_PROCESSED_PER_BATCH = Gauge(
    "stock_spark_processed_records_per_batch",
    "Records processed in the most recent Spark microbatch.",
    ("query_name",),
)
SPARK_INVALID_PER_BATCH = Gauge(
    "stock_spark_invalid_records_per_batch",
    "Invalid records observed in the most recent Spark microbatch.",
    ("query_name",),
)
SPARK_DUPLICATE_PER_BATCH = Gauge(
    "stock_spark_duplicate_records_per_batch",
    "Duplicate records observed in the most recent Spark microbatch.",
    ("query_name",),
)
SPARK_LATE_PER_BATCH = Gauge(
    "stock_spark_late_records_per_batch",
    "Late records dropped in the most recent Spark microbatch.",
    ("query_name",),
)
SPARK_BATCH_DURATION = Gauge(
    "stock_spark_batch_duration_seconds",
    "Execution duration of the most recent Spark microbatch.",
    ("query_name",),
)
SPARK_PROCESSING_LATENCY = Gauge(
    "stock_spark_processing_latency_seconds",
    "Processing latency of the most recent Spark microbatch.",
    ("query_name",),
)


def start_metrics_server_from_env(variable_name: str) -> None:
    """Expose the shared registry when its application port is configured."""
    raw_port = _environment_value(variable_name)
    if not raw_port:
        return
    try:
        port = int(raw_port)
    except ValueError as error:
        raise ValueError(f"{variable_name} must be a TCP port") from error
    if not 1 <= port <= 65535:
        raise ValueError(f"{variable_name} must be between 1 and 65535")
    try:
        start_http_server(port, addr="0.0.0.0", registry=REGISTRY)
    except OSError:
        logger.exception(
            "Could not start Prometheus metrics endpoint",
            extra={"port": port, "environment_variable": variable_name},
        )


def _result_value(result: object, name: str) -> float:
    if isinstance(result, Mapping):
        value = result.get(name, 0)
        return float(value) if type(value) in (int, float) else 0.0
    if name == "rows_written" and hasattr(result, "rows_inserted"):
        return float(getattr(result, "rows_inserted"))
    value = getattr(result, name, 0)
    return float(value) if type(value) in (int, float) else 0.0


def _push_stage_metrics(
    stage: PipelineStage,
    result: object,
    *,
    success: bool,
    started_at: float,
    pushgateway_url: str,
    metric_values: Mapping[str, float] | None = None,
) -> None:
    registry = CollectorRegistry()
    now = time.time()
    Gauge(
        "stock_pipeline_stage_last_run_success",
        "Whether the latest run of a historical pipeline stage succeeded.",
        ("stage",),
        registry=registry,
    ).labels(stage).set(int(success))
    Gauge(
        "stock_pipeline_stage_last_run_timestamp_seconds",
        "Unix timestamp of the latest historical pipeline stage run.",
        ("stage",),
        registry=registry,
    ).labels(stage).set(now)
    Gauge(
        "stock_pipeline_stage_last_run_duration_seconds",
        "Duration of the latest historical pipeline stage run.",
        ("stage",),
        registry=registry,
    ).labels(stage).set(max(0.0, time.monotonic() - started_at))
    if success:
        Gauge(
            "stock_pipeline_stage_last_success_timestamp_seconds",
            "Unix timestamp of the last successful historical stage run.",
            ("stage",),
            registry=registry,
        ).labels(stage).set(now)

    metrics = (
        ("files_processed", "stock_pipeline_stage_files_processed"),
        ("files_skipped", "stock_pipeline_stage_files_skipped"),
        ("rows_processed", "stock_pipeline_stage_rows_processed"),
        ("rows_written", "stock_pipeline_stage_rows_written"),
        ("invalid_rows", "stock_pipeline_stage_invalid_rows"),
        ("duplicate_rows", "stock_pipeline_stage_duplicate_rows"),
    )
    for attribute, metric_name in metrics:
        Gauge(
            metric_name,
            f"Latest {attribute.replace('_', ' ')} for a historical stage.",
            ("stage",),
            registry=registry,
        ).labels(stage).set(
            (metric_values or {}).get(attribute, _result_value(result, attribute))
        )

    quality_issues = getattr(result, "quality_issues", {})
    if isinstance(quality_issues, Mapping):
        issue_metric = Gauge(
            "stock_pipeline_quality_issues",
            "Latest bounded data-quality issue counts by pipeline stage.",
            ("stage", "issue_type"),
            registry=registry,
        )
        for issue_type in _QUALITY_ISSUE_TYPES:
            count = quality_issues.get(issue_type, 0)
            if type(count) is int:
                issue_metric.labels(stage, issue_type).set(count)

    try:
        pushadd_to_gateway(
            pushgateway_url,
            job="stock_historical_pipeline",
            grouping_key={"stage": stage},
            registry=registry,
            timeout=2,
        )
    except (OSError, URLError, ValueError):
        logger.exception(
            "Could not publish historical pipeline metrics",
            extra={"stage": stage, "pushgateway_url": pushgateway_url},
        )


def observe_pipeline_stage(
    stage: PipelineStage,
    operation: Callable[[], ResultT],
    *,
    pushgateway_url: str | None = None,
    metric_reader: Callable[[ResultT], Mapping[str, float]] | None = None,
) -> ResultT:
    """Run one stage and push its final result without masking pipeline errors."""
    gateway = (
        _environment_value("PROMETHEUS_PUSHGATEWAY_URL")
        if pushgateway_url is None
        else pushgateway_url.strip()
    )
    if not gateway:
        return operation()

    started_at = time.monotonic()
    result: ResultT | None = None
    metric_values: Mapping[str, float] = {}
    success = False
    try:
        result = operation()
        success = True
        if metric_reader is not None:
            metric_values = metric_reader(result)
        return result
    finally:
        _push_stage_metrics(
            stage,
            result,
            success=success,
            started_at=started_at,
            pushgateway_url=gateway,
            metric_values=metric_values,
        )
