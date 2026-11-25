import sys

import pytest

from stock_market_platform import cli
from stock_market_platform.config import KafkaSettings
from stock_market_platform.kafka.producer import DeliverySummary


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
