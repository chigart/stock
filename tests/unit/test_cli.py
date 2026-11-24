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
