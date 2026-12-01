import asyncio
import sys
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone

import pytest

from stock_market_platform import cli
from stock_market_platform.config import ClickHouseSettings, KafkaSettings
from stock_market_platform.kafka.producer import DeliverySummary
from stock_market_platform.providers.alpaca.config import (
    AlpacaConfigurationError,
    AlpacaSettings,
)
from stock_market_platform.providers.alpaca.mapper import (
    AlpacaProviderMessage,
    map_alpaca_message,
)


def test_main_reports_kafka_connection_errors(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["stock-market-platform"])
    monkeypatch.setattr(cli, "load_settings", KafkaSettings)

    def fail_connection(_settings: KafkaSettings) -> None:
        raise OSError("broker unavailable")

    monkeypatch.setattr(cli, "get_broker_metadata", fail_connection)

    assert cli.main() == 1
    assert capsys.readouterr().err == (
        "Kafka connection check failed: broker unavailable\n"
    )


def test_main_initializes_topics(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "load_settings", KafkaSettings)
    monkeypatch.setattr(
        cli,
        "initialize_topics",
        lambda _admin: (("market.trades", True), ("market.quotes", False)),
    )

    assert cli.main(["topics", "init"]) == 0
    assert capsys.readouterr().out == (
        "Created topic market.trades\nVerified existing topic market.quotes\n"
    )


def test_clickhouse_init_initializes_schema_without_connecting_to_kafka(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    class FakeClickHouseClient:
        def __init__(self, settings: ClickHouseSettings) -> None:
            assert settings.password == "test-password"
            self.initialized = False
            self.closed = False

        def initialize_schema(self) -> None:
            self.initialized = True

        def close(self) -> None:
            self.closed = True

    clients: list[FakeClickHouseClient] = []

    def create_client(settings: ClickHouseSettings) -> FakeClickHouseClient:
        client = FakeClickHouseClient(settings)
        clients.append(client)
        return client

    monkeypatch.setattr(
        cli,
        "load_clickhouse_settings",
        lambda: ClickHouseSettings(password="test-password"),
    )
    monkeypatch.setattr(cli, "ClickHouseClient", create_client)
    monkeypatch.setattr(
        cli,
        "load_settings",
        lambda: pytest.fail("ClickHouse initialization must not load Kafka settings"),
    )

    assert cli.main(["clickhouse", "init"]) == 0
    assert clients[0].initialized
    assert clients[0].closed
    assert capsys.readouterr().out == "ClickHouse schema initialized\n"


def test_clickhouse_init_reports_schema_errors(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from clickhouse_connect.driver.exceptions import ProgrammingError

    class FailedClickHouseClient:
        def __init__(self, _settings: ClickHouseSettings) -> None:
            self.closed = False

        def initialize_schema(self) -> None:
            raise ProgrammingError("schema rejected")

        def close(self) -> None:
            self.closed = True

    clients: list[FailedClickHouseClient] = []

    def create_client(settings: ClickHouseSettings) -> FailedClickHouseClient:
        client = FailedClickHouseClient(settings)
        clients.append(client)
        return client

    monkeypatch.setattr(
        cli,
        "load_clickhouse_settings",
        lambda: ClickHouseSettings(password="test-password"),
    )
    monkeypatch.setattr(cli, "ClickHouseClient", create_client)

    assert cli.main(["clickhouse", "init"]) == 1
    assert clients[0].closed
    assert capsys.readouterr().err == (
        "ClickHouse schema initialization failed: schema rejected\n"
    )


def test_stream_command_initializes_topics_and_runs_spark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}
    settings = object()
    admin = object()

    def initialize(value: object) -> tuple[tuple[str, bool], ...]:
        captured["admin"] = value
        return ()

    def run(value: object) -> int:
        captured["settings"] = value
        return 0

    monkeypatch.setattr(cli, "load_settings", lambda: "kafka-settings")
    monkeypatch.setattr(cli, "KafkaAdmin", lambda value: admin)
    monkeypatch.setattr(cli, "initialize_topics", initialize)
    monkeypatch.setattr(cli, "load_spark_settings", lambda: settings)
    monkeypatch.setattr(cli, "run_streaming_application", run)
    monkeypatch.setattr(cli, "run_stream_process", lambda callback: callback())

    assert cli.main(["stream", "start"]) == 0
    assert captured == {"admin": admin, "settings": settings}


def test_stream_requires_an_explicit_subcommand() -> None:
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["stream"])

    assert exc_info.value.code == 2


def test_stream_status_reports_process_state(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "active_stream_pid", lambda: 1234)

    assert cli.main(["stream", "status"]) == 0
    assert capsys.readouterr().out == (
        "Spark streaming process is running (PID 1234)\n"
    )


def test_stream_stop_reports_graceful_shutdown(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "stop_stream_process", lambda: True)

    assert cli.main(["stream", "stop"]) == 0
    assert capsys.readouterr().out == "Spark streaming stopped gracefully\n"


def test_main_reports_topic_initialization_errors(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "load_settings", KafkaSettings)

    def fail_initialization(_admin: object) -> None:
        raise cli.TopicConfigurationError("configuration mismatch")

    monkeypatch.setattr(cli, "initialize_topics", fail_initialization)

    assert cli.main(["topics", "init"]) == 1
    assert capsys.readouterr().err == (
        "Kafka topic initialization failed: configuration mismatch\n"
    )


def test_produce_command_publishes_configured_synthetic_events(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    published = []

    class FakeEventProducer:
        def __init__(self, settings: KafkaSettings) -> None:
            assert settings.client_id == "stock-market-platform"
            self.delivery_summary = DeliverySummary(0, 0, 0)

        def publish(self, event: object) -> None:
            published.append(event)
            self.delivery_summary = DeliverySummary(len(published), len(published), 0)

        def poll(self, timeout: float) -> int:
            assert timeout == 0
            return 0

        def flush(self, timeout: float) -> int:
            assert timeout == 10
            return 0

    monkeypatch.setattr(cli, "load_settings", KafkaSettings)
    monkeypatch.setattr(cli, "KafkaEventProducer", FakeEventProducer)

    assert (
        cli.main(
            [
                "produce",
                "--type",
                "trade",
                "--count",
                "2",
                "--rate",
                "1000",
                "--seed",
                "42",
                "--symbols",
                "test",
            ]
        )
        == 0
    )

    assert [event.symbol for event in published] == ["TEST", "TEST"]
    assert [event.source for event in published] == ["synthetic", "synthetic"]
    assert capsys.readouterr().out == (
        "Delivery summary: submitted=2 delivered=2 failed=0 pending=0\n"
    )


def test_produce_command_returns_failure_for_pending_messages(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class PendingEventProducer:
        def __init__(self, settings: KafkaSettings) -> None:
            assert settings.client_id == "stock-market-platform"
            self.delivery_summary = DeliverySummary(0, 0, 0)

        def publish(self, event: object) -> None:
            assert event is not None
            self.delivery_summary = DeliverySummary(1, 0, 0)

        def poll(self, timeout: float) -> int:
            assert timeout == 0
            return 0

        def flush(self, timeout: float) -> int:
            assert timeout == 10
            return 1

    monkeypatch.setattr(cli, "load_settings", KafkaSettings)
    monkeypatch.setattr(cli, "KafkaEventProducer", PendingEventProducer)

    assert cli.main(["produce", "--type", "quote", "--count", "1"]) == 1
    assert "pending=1" in capsys.readouterr().out


def test_produce_flushes_pending_messages_when_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class InterruptibleProducer:
        def __init__(self, settings: KafkaSettings) -> None:
            assert settings.client_id == "stock-market-platform"
            self.delivery_summary = DeliverySummary(0, 0, 0)
            self.published = 0
            self.flushed = False

        def publish(self, event: object) -> None:
            assert event is not None
            self.published += 1

        def poll(self, timeout: float) -> int:
            assert timeout == 0
            return 0

        def flush(self, timeout: float) -> int:
            assert timeout == 10
            self.flushed = True
            return 0

    producers: list[InterruptibleProducer] = []

    def create_producer(settings: KafkaSettings) -> InterruptibleProducer:
        producer = InterruptibleProducer(settings)
        producers.append(producer)
        return producer

    def interrupt(delay: float) -> None:
        assert delay > 0
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "load_settings", KafkaSettings)
    monkeypatch.setattr(cli, "KafkaEventProducer", create_producer)
    monkeypatch.setattr(cli.time, "sleep", interrupt)

    with pytest.raises(KeyboardInterrupt):
        cli.main(["produce", "--type", "trade", "--count", "2", "--rate", "1"])

    assert producers[0].published == 1
    assert producers[0].flushed


def test_produce_command_rejects_invalid_count() -> None:
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["produce", "--type", "trade", "--count", "-1"])

    assert exc_info.value.code == 2


def test_consume_command_enables_pre_commit_failure_simulation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class SimulatedConsumer:
        def __init__(
            self,
            settings: KafkaSettings,
            topics: list[str],
            group_id: str,
            max_messages: int | None,
            simulate_crash_before_commit: bool,
        ) -> None:
            assert settings == KafkaSettings()
            assert topics == ["market.trades"]
            assert group_id == "phase9-test"
            assert max_messages is None
            assert simulate_crash_before_commit
            self.closed = False

        def run(self, timeout: float) -> int:
            assert timeout == 1.0
            return 1

        def close(self) -> None:
            self.closed = True

    consumers: list[SimulatedConsumer] = []

    def create_consumer(
        settings: KafkaSettings,
        topics: list[str],
        group_id: str | None,
        max_messages: int | None,
        simulate_crash_before_commit: bool,
    ) -> SimulatedConsumer:
        assert group_id is not None
        consumer = SimulatedConsumer(
            settings,
            topics,
            group_id,
            max_messages,
            simulate_crash_before_commit,
        )
        consumers.append(consumer)
        return consumer

    monkeypatch.setattr(cli, "load_settings", KafkaSettings)
    monkeypatch.setattr(cli, "KafkaEventConsumer", create_consumer)

    result = cli.main(
        [
            "consume",
            "--topics",
            "market.trades",
            "--group-id",
            "phase9-test",
            "--simulate-crash-before-commit",
        ]
    )
    assert result == 1
    assert consumers[0].closed


def test_ingest_dry_run_uses_fakepaca_without_connecting_to_kafka(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class FakeClient:
        def __init__(
            self,
            settings: AlpacaSettings,
            sink: Callable[[AlpacaProviderMessage], Awaitable[None]],
        ) -> None:
            assert settings.stream_mode == "test"
            assert settings.symbols == ("FAKEPACA",)
            assert settings.channels == ("trades",)
            self.sink = sink

        def run(self) -> None:
            message = map_alpaca_message(
                {
                    "T": "t",
                    "S": "FAKEPACA",
                    "t": "2026-01-02T15:30:00Z",
                    "i": 1,
                    "x": "D",
                    "p": 10,
                    "s": 2,
                },
                handler_kind="trade",
                feed="iex",
                received_at=datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc),
                stream_mode="test",
            )
            asyncio.run(self.sink(message))

        def stop(self) -> None:
            pass

    monkeypatch.setattr(
        cli,
        "load_alpaca_settings",
        lambda: AlpacaSettings(api_key="test-key", secret_key="test-secret"),
    )
    monkeypatch.setattr(cli, "AlpacaClient", FakeClient)
    monkeypatch.setattr(
        cli,
        "load_settings",
        lambda: pytest.fail("dry-run must not load Kafka settings"),
    )

    assert (
        cli.main(
            [
                "ingest",
                "alpaca",
                "--test-stream",
                "--channels",
                "trades",
                "--dry-run",
            ]
        )
        == 0
    )
    assert capsys.readouterr().out == (
        "Alpaca dry-run listening: mode=test feed=iex "
        "symbols=FAKEPACA channels=trades\n"
        "Dry-run summary: messages=1 (trade=1)\n"
    )


def test_ingest_reports_missing_alpaca_credentials(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def missing_credentials() -> AlpacaSettings:
        raise AlpacaConfigurationError("Missing required Alpaca credentials")

    monkeypatch.setattr(cli, "load_alpaca_settings", missing_credentials)

    assert cli.main(["ingest", "alpaca"]) == 1
    assert capsys.readouterr().err == (
        "Alpaca configuration failed: Missing required Alpaca credentials\n"
    )


def test_ingest_configuration_errors_do_not_expose_credentials(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        cli,
        "load_alpaca_settings",
        lambda: AlpacaSettings(
            api_key="private-api-key", secret_key="private-secret-key"
        ),
    )

    assert (
        cli.main(
            [
                "ingest",
                "alpaca",
                "--test-stream",
                "--symbols",
                "AAPL",
            ]
        )
        == 1
    )
    error = capsys.readouterr().err
    assert "requires only FAKEPACA" in error
    assert "private-api-key" not in error
    assert "private-secret-key" not in error


def test_ingest_live_passes_options_to_application(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    class FakeApplication:
        def __init__(
            self, alpaca_settings: AlpacaSettings, kafka_settings: KafkaSettings
        ) -> None:
            captured["alpaca_settings"] = alpaca_settings
            captured["kafka_settings"] = kafka_settings

        def run(self) -> None:
            captured["ran"] = True

    monkeypatch.setattr(
        cli,
        "load_alpaca_settings",
        lambda: AlpacaSettings(api_key="test-key", secret_key="test-secret"),
    )
    monkeypatch.setattr(cli, "load_settings", KafkaSettings)
    monkeypatch.setattr(cli, "AlpacaIngestionApplication", FakeApplication)

    assert (
        cli.main(
            [
                "ingest",
                "alpaca",
                "--symbols",
                "aapl",
                "msft",
                "--channels",
                "quotes",
                "bars",
            ]
        )
        == 0
    )
    settings = captured["alpaca_settings"]
    assert isinstance(settings, AlpacaSettings)
    assert settings.symbols == ("AAPL", "MSFT")
    assert settings.channels == ("quotes", "bars")
    assert captured["kafka_settings"] == KafkaSettings()
    assert captured["ran"] is True
