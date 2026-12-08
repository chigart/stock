import pytest
from pydantic import ValidationError

from stock_market_platform.config import SparkSettings, load_spark_settings


def test_spark_settings_defaults_and_environment_values() -> None:
    defaults = SparkSettings()

    assert defaults.master == "local[2]"
    assert defaults.app_name == "market-stream-processing"
    assert defaults.kafka_bootstrap_servers == "localhost:9092"
    assert defaults.checkpoint_dir.as_posix() == "data/checkpoints"
    assert defaults.driver_memory == "4g"
    assert defaults.shuffle_partitions == 4
    assert defaults.ui_port == 4040
    assert defaults.watermark_delay == "2 minutes"
    assert defaults.trigger_interval == "10 seconds"

    settings = load_spark_settings(
        {
            "SPARK_MASTER": "local[1]",
            "SPARK_APP_NAME": "test-stream",
            "KAFKA_BOOTSTRAP_SERVERS": "broker.example:19092",
            "SPARK_CHECKPOINT_DIR": "/tmp/spark-checkpoints",
            "SPARK_DRIVER_MEMORY": "2g",
            "SPARK_SHUFFLE_PARTITIONS": "2",
            "SPARK_UI_PORT": "4041",
            "SPARK_LOG_LEVEL": "INFO",
            "SPARK_KAFKA_STARTING_OFFSETS": '{"market.trades":{"0":12,"1":-2}}',
            "STREAMING_WATERMARK_DELAY": "5 minutes",
            "STREAMING_TRIGGER_INTERVAL": "1 second",
        }
    )

    assert settings.master == "local[1]"
    assert settings.app_name == "test-stream"
    assert settings.kafka_bootstrap_servers == "broker.example:19092"
    assert settings.checkpoint_dir.as_posix() == "/tmp/spark-checkpoints"
    assert settings.driver_memory == "2g"
    assert settings.shuffle_partitions == 2
    assert settings.ui_port == 4041
    assert settings.log_level == "INFO"
    assert settings.kafka_starting_offsets == '{"market.trades":{"0":12,"1":-2}}'
    assert settings.watermark_delay == "5 minutes"
    assert settings.trigger_interval == "1 second"
    assert SparkSettings(master="spark://host.docker.internal:7077").master == (
        "spark://host.docker.internal:7077"
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("master", ""),
        ("checkpoint_dir", ""),
        ("driver_memory", "4gb"),
        ("shuffle_partitions", 0),
        ("ui_port", 0),
        ("ui_port", 65536),
        ("log_level", "VERBOSE"),
        ("watermark_delay", "0 seconds"),
        ("trigger_interval", "10"),
        ("kafka_starting_offsets", "invalid"),
        ("kafka_starting_offsets", '{"market.trades":{"-1":0}}'),
        ("kafka_starting_offsets", '{"market.trades":{"0":-3}}'),
    ],
)
def test_spark_settings_reject_invalid_values(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        SparkSettings.model_validate({field: value})


@pytest.mark.parametrize(
    "offsets",
    ["earliest", "latest", '{"market.trades":{"0":-2,"1":14}}'],
)
def test_spark_settings_accept_supported_starting_offsets(offsets: str) -> None:
    assert SparkSettings(kafka_starting_offsets=offsets).kafka_starting_offsets == offsets
