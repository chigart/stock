import logging
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from prometheus_client import REGISTRY, generate_latest

pytest.importorskip("pyspark")

from stock_market_platform.spark.metrics import register_event_time_metrics


def test_event_time_listener_logs_watermark_and_dropped_rows(caplog) -> None:
    listeners: list[Any] = []
    spark = cast(
        Any,
        SimpleNamespace(streams=SimpleNamespace(addListener=listeners.append)),
    )

    register_event_time_metrics(spark)
    listener = listeners[0]

    progress = SimpleNamespace(
        name="processed-trades",
        batchId=4,
        eventTime={"watermark": "2026-01-02T15:28:00Z"},
        inputRowsPerSecond=12.5,
        processedRowsPerSecond=8.5,
        durationMs={"triggerExecution": 1200, "addBatch": 900},
        observedMetrics={
            "processed-trades.valid": {"record_count": 10},
            "processed-trades.processed": {"record_count": 6},
        },
        stateOperators=[
            SimpleNamespace(numRowsDroppedByWatermark=2),
            SimpleNamespace(numRowsDroppedByWatermark=1),
        ],
    )
    with caplog.at_level(
        logging.INFO, logger="stock_market_platform.spark.metrics"
    ):
        listener.onQueryProgress(SimpleNamespace(progress=progress))

    record = caplog.records[-1]
    assert record.getMessage() == "Spark streaming batch processed"
    assert record.__dict__["query_name"] == "processed-trades"
    assert record.__dict__["batch_id"] == 4
    assert record.__dict__["input_records_per_second"] == 12.5
    assert record.__dict__["processed_records_per_second"] == 8.5
    assert record.__dict__["duplicate_records"] == 1
    assert record.__dict__["watermark"] == "2026-01-02T15:28:00Z"
    assert record.__dict__["late_rows_dropped"] == 3
    assert record.__dict__["late_records"] == 3
    assert record.__dict__["batch_duration_ms"] == 1200
    assert record.__dict__["processing_latency_ms"] == 900
    assert record.__dict__["kafka_publish_errors"] == 0

    metrics = generate_latest(REGISTRY).decode()
    assert 'stock_spark_input_records_per_batch{query_name="processed-trades"}' in metrics
    assert 'stock_spark_late_records_per_batch{query_name="processed-trades"} 3.0' in metrics


def test_invalid_record_count_is_reported_from_observed_metrics(caplog) -> None:
    listeners: list[Any] = []
    spark = cast(
        Any,
        SimpleNamespace(streams=SimpleNamespace(addListener=listeners.append)),
    )
    register_event_time_metrics(spark)
    listener = listeners[0]
    progress = SimpleNamespace(
        name="dead-letter-trades",
        batchId=5,
        eventTime={},
        inputRowsPerSecond=2.0,
        processedRowsPerSecond=2.0,
        durationMs={"triggerExecution": 50, "addBatch": 20},
        observedMetrics={"dead-letter-trades.invalid": {"record_count": 2}},
        stateOperators=[],
    )

    with caplog.at_level(
        logging.INFO, logger="stock_market_platform.spark.metrics"
    ):
        listener.onQueryProgress(SimpleNamespace(progress=progress))

    assert caplog.records[-1].__dict__["invalid_records"] == 2


def test_query_termination_uses_name_from_started_event(caplog) -> None:
    listeners: list[Any] = []
    spark = cast(
        Any,
        SimpleNamespace(streams=SimpleNamespace(addListener=listeners.append)),
    )
    register_event_time_metrics(spark)
    listener = listeners[0]
    query_id = uuid4()
    run_id = uuid4()

    with caplog.at_level(
        logging.ERROR, logger="stock_market_platform.spark.metrics"
    ):
        listener.onQueryStarted(
            SimpleNamespace(
                name="processed-quotes",
                id=query_id,
                runId=run_id,
            )
        )
        listener.onQueryTerminated(
            SimpleNamespace(
                id=query_id,
                runId=run_id,
                exception="Kafka broker unavailable",
            )
        )

    record = caplog.records[-1]
    assert record.getMessage() == "Spark streaming query terminated with an error"
    assert record.__dict__["query_name"] == "processed-quotes"
    assert record.__dict__["query_status"] == "failed"
    assert record.__dict__["kafka_publish_errors"] == 1
