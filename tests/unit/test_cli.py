import sys

import pytest

from stock_market_platform import cli
from stock_market_platform.config import KafkaSettings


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
