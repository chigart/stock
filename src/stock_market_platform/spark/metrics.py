"""Structured Streaming event-time metrics."""

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming.listener import (
        QueryProgressEvent,
        QueryStartedEvent,
        QueryTerminatedEvent,
        StreamingQueryProgress,
    )

logger = logging.getLogger(__name__)


def dropped_late_rows(progress: StreamingQueryProgress) -> int:
    """Return the number of rows Spark dropped behind a watermark in one batch."""
    return sum(
        operator.numRowsDroppedByWatermark for operator in progress.stateOperators
    )


def register_event_time_metrics(spark: SparkSession) -> None:
    """Log each streaming batch's watermark and late-row drop count."""
    from pyspark.sql.streaming.listener import StreamingQueryListener

    class EventTimeMetricsListener(StreamingQueryListener):
        def onQueryStarted(self, event: QueryStartedEvent) -> None:
            del event
            return None

        def onQueryProgress(self, event: QueryProgressEvent) -> None:
            progress = event.progress
            logger.info(
                "Spark event-time progress",
                extra={
                    "query_name": progress.name,
                    "batch_id": progress.batchId,
                    "watermark": progress.eventTime.get("watermark"),
                    "late_rows_dropped": dropped_late_rows(progress),
                },
            )

        def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
            del event
            return None

    spark.streams.addListener(EventTimeMetricsListener())
