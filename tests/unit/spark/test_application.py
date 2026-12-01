from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest
from confluent_kafka import KafkaException

from stock_market_platform.config import ClickHouseSettings, SparkSettings
from stock_market_platform.spark import application
from stock_market_platform.spark.schemas import MarketEventType


class _Query:
    def __init__(self) -> None:
        self.isActive = True
        self.stopped = False
        self.lastProgress = None

    def stop(self) -> None:
        self.isActive = False
        self.stopped = True

    def awaitTermination(self, timeout: int) -> bool:
        assert timeout == application._SHUTDOWN_TIMEOUT_SECONDS
        return not self.isActive

    def exception(self) -> RuntimeError | None:
        return None


class _Spark:
    def __init__(self) -> None:
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True


def _patch_query_starters(monkeypatch, calls: list[str]) -> None:
    def start_processed(
        _spark, _settings, event_type: MarketEventType
    ) -> _Query:
        calls.append(f"processed-{event_type}")
        return _Query()

    def start_dead_letter(
        _spark, _settings, event_type: MarketEventType
    ) -> _Query:
        calls.append(f"dead-letter-{event_type}")
        return _Query()

    def start_aggregation(_spark, _settings) -> _Query:
        calls.append("trade-1m-aggregation")
        return _Query()

    def start_clickhouse(
        _spark, _settings, _clickhouse_settings, _dataset, query_name: str
    ) -> _Query:
        calls.append(query_name)
        return _Query()

    monkeypatch.setattr(application, "_start_processed_query", start_processed)
    monkeypatch.setattr(application, "_start_dead_letter_query", start_dead_letter)
    monkeypatch.setattr(application, "_start_aggregation_query", start_aggregation)
    monkeypatch.setattr(application, "_start_clickhouse_query", start_clickhouse)


def test_starts_each_market_query_independently(monkeypatch) -> None:
    calls: list[str] = []
    _patch_query_starters(monkeypatch, calls)
    runner = application.SparkStreamingApplication(
        cast(Any, _Spark()),
        SparkSettings(checkpoint_dir=Path("/tmp/checkpoints")),
        ClickHouseSettings(password="test-password"),
    )

    runner._start_queries()

    assert calls == [
        "processed-trade",
        "processed-quote",
        "processed-bar",
        "trade-1m-aggregation",
        "clickhouse-trades",
        "clickhouse-quotes",
        "clickhouse-bars",
        "clickhouse-trade-aggregates-1m",
        "dead-letter-trade",
        "dead-letter-quote",
        "dead-letter-bar",
    ]
    assert set(runner.query_statuses) == {
        "processed-trades",
        "processed-quotes",
        "processed-bars",
        "trade-1m-aggregation",
        "clickhouse-trades",
        "clickhouse-quotes",
        "clickhouse-bars",
        "clickhouse-trade-aggregates-1m",
        "dead-letter-trades",
        "dead-letter-quotes",
        "dead-letter-bars",
    }


def test_startup_failure_does_not_prevent_other_queries(monkeypatch) -> None:
    calls: list[str] = []
    _patch_query_starters(monkeypatch, calls)
    original_start = application._start_processed_query

    def fail_trade(spark, settings, event_type: MarketEventType) -> _Query:
        if event_type == "trade":
            raise RuntimeError("trade sink unavailable")
        return cast(Any, original_start(spark, settings, event_type))

    monkeypatch.setattr(application, "_start_processed_query", fail_trade)
    runner = application.SparkStreamingApplication(
        cast(Any, _Spark()),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
    )

    runner._start_queries()

    assert len(calls) == 10
    assert runner.query_statuses["processed-trades"] == "failed"
    assert runner.query_statuses["processed-quotes"] == "active"
    assert runner.query_statuses["processed-bars"] == "active"


def test_health_report_includes_query_progress_errors_and_kafka_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_query_starters(monkeypatch, [])

    def fail_health_check(_settings):
        raise KafkaException("broker unavailable")

    monkeypatch.setattr(application, "get_broker_metadata", fail_health_check)
    runner = application.SparkStreamingApplication(
        cast(Any, _Spark()),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
    )
    runner._start_queries()
    runner._record_failure("processed-trades", RuntimeError("Kafka broker unavailable"))

    report = runner.health_report()

    assert report["application_status"] == "degraded"
    assert report["kafka_publish_errors"] == 1
    assert report["processing_errors"] == 0
    assert report["kafka_connectivity"] == {
        "connected": False,
        "error": "broker unavailable",
    }
    assert report["queries"]["processed-trades"] == {
        "status": "failed",
        "last_successful_batch": None,
    }


def test_query_failure_is_reported_as_a_kafka_publish_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FailedQuery(_Query):
        def exception(self) -> RuntimeError:
            return RuntimeError("Kafka sink unavailable")

    monkeypatch.setattr(application, "get_broker_metadata", lambda _settings: None)
    runner = application.SparkStreamingApplication(
        cast(Any, _Spark()),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
    )
    query = FailedQuery()
    query.isActive = False
    runner._queries["processed-trades"] = cast(Any, query)

    runner._monitor_queries()

    report = runner.health_report()
    assert report["query_errors"] == {
        "processed-trades": "Kafka sink unavailable"
    }
    assert report["kafka_publish_errors"] == 1
    assert report["processing_errors"] == 0


def test_run_stops_spark_and_queries_and_restores_signal_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_query_starters(monkeypatch, [])
    spark = _Spark()
    runner = application.SparkStreamingApplication(
        cast(Any, spark),
        SparkSettings(),
        ClickHouseSettings(password="test-password"),
    )
    installed_handlers = {}
    restored_handlers = []

    monkeypatch.setattr(application.signal, "getsignal", lambda _signal: "previous")
    monkeypatch.setattr(
        application.signal,
        "signal",
        lambda signum, handler: (
            installed_handlers.__setitem__(signum, handler)
            if callable(handler)
            else restored_handlers.append((signum, handler))
        ),
    )
    monkeypatch.setattr(
        application.SparkStreamingApplication,
        "_monitor_queries",
        lambda self: self._stop_requested.set(),
    )

    assert runner.run() == 0
    assert spark.stopped
    assert len(installed_handlers) == 2
    assert restored_handlers == [
        (application.signal.SIGINT, "previous"),
        (application.signal.SIGTERM, "previous"),
    ]
    assert all(cast(_Query, query).stopped for query in runner._queries.values())
