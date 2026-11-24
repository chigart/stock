import pytest
from pydantic import ValidationError

from stock_market_platform.config import KafkaSettings, load_settings


def test_kafka_settings_model_validates_and_defaults() -> None:
    settings = KafkaSettings()

    assert settings.bootstrap_servers == "localhost:9092"
    assert settings.client_id == "stock-market-platform"


def test_kafka_settings_rejects_empty_values() -> None:
    with pytest.raises(ValidationError):
        KafkaSettings(bootstrap_servers="")
    with pytest.raises(ValidationError):
        KafkaSettings(client_id="")


def test_load_settings_reads_environment_over_dotenv() -> None:
    settings = load_settings(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "broker.example:19092",
            "KAFKA_CLIENT_ID": "unit-test-client",
        }
    )

    assert settings.bootstrap_servers == "broker.example:19092"
    assert settings.client_id == "unit-test-client"
