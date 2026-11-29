"""Lifecycle orchestration for independent market-data streaming queries."""

from __future__ import annotations

import logging
import signal
from collections.abc import Callable
from threading import Event
from types import FrameType
from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings, load_spark_settings
from stock_market_platform.spark.aggregation import write_trade_aggregation_stream
from stock_market_platform.spark.deduplication import deduplicate_market_events
from stock_market_platform.spark.quality import (
    validate_market_events,
    write_dead_letter_stream,
)
from stock_market_platform.spark.schemas import MarketEventType
from stock_market_platform.spark.session import create_spark_session
from stock_market_platform.spark.sinks import (
    serialize_events_for_kafka,
    write_kafka_stream,
)
from stock_market_platform.spark.sources import read_market_topic

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

logger = logging.getLogger(__name__)

_EVENT_TOPICS = {
    "trade": ("market.trades", "market.processed.trades"),
    "quote": ("market.quotes", "market.processed.quotes"),
    "bar": ("market.bars", "market.processed.bars"),
}
_EVENT_TYPES: tuple[MarketEventType, ...] = ("trade", "quote", "bar")
_SHUTDOWN_TIMEOUT_SECONDS = 30
SignalHandler = (
    signal.Handlers | Callable[[int, FrameType | None], object] | int | None
)


def _start_processed_query(
    spark: SparkSession,
    settings: SparkSettings,
    event_type: MarketEventType,
) -> StreamingQuery:
    input_topic, output_topic = _EVENT_TOPICS[event_type]
    source = read_market_topic(spark, settings, input_topic)
    valid, _ = validate_market_events(source, event_type)
    deduplicated = deduplicate_market_events(valid, event_type, settings)
    return write_kafka_stream(
        serialize_events_for_kafka(deduplicated),
        settings,
        topic=output_topic,
        query_name=f"processed-{event_type}s",
    )


def _start_dead_letter_query(
    spark: SparkSession,
    settings: SparkSettings,
    event_type: MarketEventType,
) -> StreamingQuery:
    input_topic, _ = _EVENT_TOPICS[event_type]
    source = read_market_topic(spark, settings, input_topic)
    _, invalid = validate_market_events(source, event_type)
    return write_dead_letter_stream(
        invalid,
        settings,
        query_name=f"dead-letter-{event_type}s",
    )


def _start_aggregation_query(
    spark: SparkSession, settings: SparkSettings
) -> StreamingQuery:
    source = read_market_topic(spark, settings, "market.trades")
    valid, _ = validate_market_events(source, "trade")
    deduplicated = deduplicate_market_events(
        valid, "trade", settings, preserve_event_time=True
    )
    return write_trade_aggregation_stream(deduplicated, settings)


class SparkStreamingApplication:
    """Start, monitor, and gracefully stop the independent Spark queries."""

    def __init__(self, spark: SparkSession, settings: SparkSettings) -> None:
        self._spark = spark
        self._settings = settings
        self._stop_requested = Event()
        self._queries: dict[str, StreamingQuery] = {}
        self._failures: dict[str, Exception] = {}
        self._prior_signal_handlers: dict[signal.Signals, SignalHandler] = {}

    @property
    def query_statuses(self) -> dict[str, str]:
        """Return the last observed active, failed, or stopped status per query."""
        statuses = {
            name: "active" if query.isActive else "stopped"
            for name, query in self._queries.items()
        }
        statuses.update({name: "failed" for name in self._failures})
        return statuses

    def _query_starters(self) -> tuple[tuple[str, Callable[[], StreamingQuery]], ...]:
        starters: list[tuple[str, Callable[[], StreamingQuery]]] = []
        for event_type in _EVENT_TYPES:
            starters.append(
                (
                    f"processed-{event_type}s",
                    lambda event_type=event_type: _start_processed_query(
                        self._spark, self._settings, event_type
                    ),
                )
            )
        starters.append(
            (
                "trade-1m-aggregation",
                lambda: _start_aggregation_query(self._spark, self._settings),
            )
        )
        for event_type in _EVENT_TYPES:
            starters.append(
                (
                    f"dead-letter-{event_type}s",
                    lambda event_type=event_type: _start_dead_letter_query(
                        self._spark, self._settings, event_type
                    ),
                )
            )
        return tuple(starters)

    def _start_queries(self) -> None:
        for name, start_query in self._query_starters():
            try:
                query = start_query()
            except Exception as error:
                self._failures[name] = error
                logger.exception(
                    "Spark streaming query failed to start",
                    extra={"query_name": name},
                )
                continue
            self._queries[name] = query
            logger.info("Spark streaming query started", extra={"query_name": name})

        if not self._queries:
            raise RuntimeError("No Spark streaming queries could be started")

    def _install_signal_handlers(self) -> None:
        def request_shutdown(signum: int, _frame: FrameType | None) -> None:
            del _frame
            logger.info(
                "Spark streaming shutdown requested",
                extra={"signal": signal.Signals(signum).name},
            )
            self._stop_requested.set()

        for signum in (signal.SIGINT, signal.SIGTERM):
            self._prior_signal_handlers[signum] = signal.getsignal(signum)
            signal.signal(signum, request_shutdown)

    def _restore_signal_handlers(self) -> None:
        for signum, handler in self._prior_signal_handlers.items():
            signal.signal(signum, handler)
        self._prior_signal_handlers.clear()

    def _monitor_queries(self) -> None:
        observed_terminations: set[str] = set()
        while not self._stop_requested.is_set():
            active_queries = 0
            for name, query in self._queries.items():
                if query.isActive:
                    active_queries += 1
                    continue
                if name in observed_terminations:
                    continue

                observed_terminations.add(name)
                try:
                    error = query.exception()
                except Exception as error:
                    self._failures[name] = error
                    logger.exception(
                        "Could not retrieve Spark streaming query failure",
                        extra={"query_name": name},
                    )
                    continue

                if error is None:
                    error = RuntimeError("Streaming query stopped unexpectedly")
                self._failures[name] = error
                logger.error(
                    "Spark streaming query terminated",
                    extra={"query_name": name, "error": str(error)},
                )

            if active_queries == 0:
                return
            self._stop_requested.wait(1)

    def _stop_queries(self) -> None:
        for name, query in self._queries.items():
            try:
                if query.isActive:
                    query.stop()
                stopped = query.awaitTermination(_SHUTDOWN_TIMEOUT_SECONDS)
                if stopped is False:
                    self._failures.setdefault(
                        name, TimeoutError("Timed out waiting for query shutdown")
                    )
                    logger.error(
                        "Timed out waiting for Spark streaming query shutdown",
                        extra={"query_name": name},
                    )
                else:
                    logger.info(
                        "Spark streaming query stopped",
                        extra={"query_name": name},
                    )
            except Exception as error:
                self._failures[name] = error
                logger.exception(
                    "Failed to stop Spark streaming query",
                    extra={"query_name": name},
                )

    def run(self) -> int:
        """Run queries until signaled or all queries terminate."""
        try:
            self._install_signal_handlers()
            self._start_queries()
            self._monitor_queries()
        finally:
            self._stop_queries()
            try:
                self._spark.stop()
            except Exception:
                logger.exception("Failed to stop Spark session")
                self._failures["spark-session"] = RuntimeError(
                    "Failed to stop Spark session"
                )
            finally:
                self._restore_signal_handlers()

        return int(bool(self._failures))


def run_streaming_application(settings: SparkSettings | None = None) -> int:
    """Create the configured Spark session and run all market streams."""
    spark_settings = settings or load_spark_settings()
    spark = create_spark_session(spark_settings)
    return SparkStreamingApplication(spark, spark_settings).run()
