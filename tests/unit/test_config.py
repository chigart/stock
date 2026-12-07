import pytest
from pydantic import ValidationError

from stock_market_platform.config import (
    PROJECT_ROOT,
    DataLakeSettings,
    KafkaSettings,
    load_data_lake_settings,
    load_settings,
)


def test_kafka_settings_model_validates_and_defaults() -> None:
    settings = KafkaSettings()

    assert settings.bootstrap_servers == "localhost:9092"
    assert settings.client_id == "stock-market-platform"
    assert settings.producer_config == {
        "bootstrap.servers": "localhost:9092",
        "client.id": "stock-market-platform",
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "max.in.flight.requests.per.connection": 5,
        "queue.buffering.max.messages": 10_000,
        "queue.buffering.max.kbytes": 65_536,
    }


def test_producer_config_uses_centralized_connection_settings() -> None:
    settings = KafkaSettings(
        bootstrap_servers="broker.example:19092",
        client_id="unit-test-client",
    )

    assert settings.producer_config["bootstrap.servers"] == "broker.example:19092"
    assert settings.producer_config["client.id"] == "unit-test-client"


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


def test_data_lake_root_defaults_to_project_data_and_accepts_environment_override(
    tmp_path,
) -> None:
    assert DataLakeSettings().root == PROJECT_ROOT / "data"
    assert load_data_lake_settings({"DATA_LAKE_ROOT": str(tmp_path)}).root == tmp_path


def test_data_lake_root_rejects_an_empty_value() -> None:
    with pytest.raises(ValidationError, match="must not be empty"):
        DataLakeSettings.model_validate({"root": " "})
