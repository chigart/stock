"""Lifecycle orchestration for independent market-data streaming queries."""

from __future__ import annotations

import logging
import signal
from collections.abc import Callable
from pathlib import Path
from threading import Event
from types import FrameType
from typing import TYPE_CHECKING, TypedDict

from confluent_kafka import KafkaException

from stock_market_platform.config import (
    ClickHouseSettings,
    KafkaSettings,
    SparkSettings,
    load_clickhouse_settings,
    load_spark_settings,
)
from stock_market_platform.kafka.admin import get_broker_metadata
from stock_market_platform.observability import start_metrics_server_from_env
from stock_market_platform.spark.aggregation import write_trade_aggregation_stream
from stock_market_platform.spark.clickhouse_sink import (
    ClickHouseDataset,
    write_clickhouse_stream,
)
from stock_market_platform.spark.deduplication import deduplicate_market_events
from stock_market_platform.spark.metrics import observe_record_count
from stock_market_platform.spark.quality import (
    validate_market_events,
    write_dead_letter_stream,
)
from stock_market_platform.spark.schemas import MarketEventType
from stock_market_platform.spark.session import create_spark_session
from stock_market_platform.spark.sinks import (
    kafka_checkpoint_location,
    serialize_events_for_kafka,
    write_kafka_stream,
)
from stock_market_platform.spark.sources import (
    read_market_topic,
    read_processed_market_topic,
    read_trade_aggregation_topic,
)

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
_CLICKHOUSE_QUERY_DATASETS: tuple[
    tuple[str, ClickHouseDataset], ...
] = (
    ("clickhouse-trades", "trade"),
    ("clickhouse-quotes", "quote"),
    ("clickhouse-bars", "bar"),
    ("clickhouse-trade-aggregates-1m", "trade_aggregate"),
)
_SHUTDOWN_TIMEOUT_SECONDS = 30
SignalHandler = (
    signal.Handlers | Callable[[int, FrameType | None], object] | int | None
)


class QueryHealthReport(TypedDict):
    status: str
    last_successful_batch: int | None


class KafkaConnectivityReport(TypedDict):
    connected: bool
    error: str | None


class StreamingHealthReport(TypedDict):
    application_status: str
    queries: dict[str, QueryHealthReport]
    processing_errors: int
    kafka_publish_errors: int
    query_errors: dict[str, str]
    kafka_connectivity: KafkaConnectivityReport


def _start_processed_query(
    spark: SparkSession,
    settings: SparkSettings,
    event_type: MarketEventType,
) -> StreamingQuery:
    input_topic, output_topic = _EVENT_TOPICS[event_type]
    query_name = f"processed-{event_type}s"
    source = read_market_topic(spark, settings, input_topic)
    valid, _ = validate_market_events(source, event_type)
    valid = observe_record_count(valid, f"{query_name}.valid")
    deduplicated = deduplicate_market_events(valid, event_type, settings)
    records = observe_record_count(
        serialize_events_for_kafka(deduplicated), f"{query_name}.processed"
    )
    return write_kafka_stream(
        records,
        settings,
        topic=output_topic,
        query_name=query_name,
    )


def _start_dead_letter_query(
    spark: SparkSession,
    settings: SparkSettings,
    event_type: MarketEventType,
) -> StreamingQuery:
    input_topic, _ = _EVENT_TOPICS[event_type]
    query_name = f"dead-letter-{event_type}s"
    source = read_market_topic(spark, settings, input_topic)
    _, invalid = validate_market_events(source, event_type)
    invalid = observe_record_count(invalid, f"{query_name}.invalid")
    return write_dead_letter_stream(
        invalid,
        settings,
        query_name=query_name,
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


def _start_clickhouse_query(
    spark: SparkSession,
    settings: SparkSettings,
    clickhouse_settings: ClickHouseSettings,
    dataset: ClickHouseDataset,
    query_name: str,
) -> StreamingQuery:
    if dataset == "trade_aggregate":
        events = read_trade_aggregation_topic(spark, settings)
    else:
        events = read_processed_market_topic(spark, settings, dataset)
    return write_clickhouse_stream(
        events,
        settings,
        clickhouse_settings,
        dataset=dataset,
        query_name=query_name,
    )


class SparkStreamingApplication:
    """Start, monitor, and gracefully stop the independent Spark queries."""

    def __init__(
        self,
        spark: SparkSession,
        settings: SparkSettings,
        clickhouse_settings: ClickHouseSettings,
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._clickhouse_settings = clickhouse_settings
        self._stop_requested = Event()
        self._queries: dict[str, StreamingQuery] = {}
        self._failures: dict[str, Exception] = {}
        self._processing_errors = 0
        self._kafka_publish_errors = 0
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
        starters.extend(
            (
                query_name,
                lambda dataset=dataset, query_name=query_name: _start_clickhouse_query(
                    self._spark,
                    self._settings,
                    self._clickhouse_settings,
                    dataset,
                    query_name,
                ),
            )
            for query_name, dataset in _CLICKHOUSE_QUERY_DATASETS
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
            checkpoint = Path(kafka_checkpoint_location(self._settings, name))
            if checkpoint.exists():
                logger.info(
                    "Spark checkpoint available for query recovery",
                    extra={"query_name": name, "checkpoint": str(checkpoint)},
                )
            try:
                query = start_query()
            except Exception as error:
                self._record_failure(name, error)
                logger.exception(
                    "Spark streaming query failed to start",
                    extra={"query_name": name},
                )
                continue
            self._queries[name] = query
            logger.info("Spark streaming query started", extra={"query_name": name})

        if not self._queries:
            raise RuntimeError("No Spark streaming queries could be started")

    def _record_failure(self, name: str, error: Exception) -> None:
        if name in self._failures:
            return
        self._failures[name] = error
        if "kafka" in str(error).lower() or "broker" in str(error).lower():
            self._kafka_publish_errors += 1
        else:
            self._processing_errors += 1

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
                    self._record_failure(name, error)
                    logger.exception(
                        "Could not retrieve Spark streaming query failure",
                        extra={"query_name": name},
                    )
                    continue

                if error is None:
                    error = RuntimeError("Streaming query stopped unexpectedly")
                self._record_failure(name, error)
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
                    self._record_failure(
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
                self._record_failure(name, error)
                logger.exception(
                    "Failed to stop Spark streaming query",
                    extra={"query_name": name},
                )

    def run(self) -> int:
        """Run queries until signaled or all queries terminate."""
        logger.info(
            "Spark streaming application starting",
            extra={
                "app_name": self._settings.app_name,
                "kafka_bootstrap_servers": self._settings.kafka_bootstrap_servers,
                "checkpoint_dir": str(self._settings.checkpoint_dir),
            },
        )
        try:
            start_metrics_server_from_env("PROMETHEUS_SPARK_METRICS_PORT")
            self._install_signal_handlers()
            self._start_queries()
            self._report_health("startup")
            self._monitor_queries()
        finally:
            logger.info("Spark streaming application shutting down")
            self._stop_queries()
            try:
                self._spark.stop()
            except Exception:
                logger.exception("Failed to stop Spark session")
                self._record_failure(
                    "spark-session", RuntimeError("Failed to stop Spark session")
                )
            finally:
                self._report_health("shutdown")
                self._restore_signal_handlers()

        return int(bool(self._failures))

    def health_report(self) -> StreamingHealthReport:
        """Return query, error, and Kafka connectivity status for this application."""
        query_reports: dict[str, QueryHealthReport] = {}
        for name, query in self._queries.items():
            progress = query.lastProgress
            query_reports[name] = {
                "status": self.query_statuses[name],
                "last_successful_batch": (
                    progress.batchId if progress is not None else None
                ),
            }

        try:
            get_broker_metadata(
                KafkaSettings(
                    bootstrap_servers=self._settings.kafka_bootstrap_servers
                )
            )
        except (KafkaException, OSError, TimeoutError) as error:
            kafka_connectivity: KafkaConnectivityReport = {
                "connected": False,
                "error": str(error),
            }
        else:
            kafka_connectivity = {"connected": True, "error": None}

        active_queries = any(
            status == "active" for status in self.query_statuses.values()
        )
        application_status = "running" if active_queries else "stopped"
        if self._failures or not kafka_connectivity["connected"]:
            application_status = "degraded"

        return {
            "application_status": application_status,
            "queries": query_reports,
            "processing_errors": self._processing_errors,
            "kafka_publish_errors": self._kafka_publish_errors,
            "query_errors": {
                name: str(error) for name, error in self._failures.items()
            },
            "kafka_connectivity": kafka_connectivity,
        }

    def _report_health(self, phase: str) -> None:
        report = self.health_report()
        log = (
            logger.warning
            if report["application_status"] == "degraded"
            else logger.info
        )
        log("Spark streaming application health", extra={"phase": phase, **report})


def run_streaming_application(settings: SparkSettings | None = None) -> int:
    """Create the configured Spark session and run all market streams."""
    spark_settings = settings or load_spark_settings()
    clickhouse_settings = load_clickhouse_settings()
    spark = create_spark_session(spark_settings)
    return SparkStreamingApplication(
        spark,
        spark_settings,
        clickhouse_settings,
    ).run()
