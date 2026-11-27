import logging
from types import SimpleNamespace
from typing import Any, cast

import pytest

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
        name="trades",
        batchId=4,
        eventTime={"watermark": "2026-01-02T15:28:00Z"},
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
    assert record.getMessage() == "Spark event-time progress"
    assert record.__dict__["query_name"] == "trades"
    assert record.__dict__["batch_id"] == 4
    assert record.__dict__["watermark"] == "2026-01-02T15:28:00Z"
    assert record.__dict__["late_rows_dropped"] == 3
