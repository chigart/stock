from uuid import uuid4

import pytest

from tests.infrastructure.config import (
    IntegrationConfigurationError,
    IntegrationSettings,
)


def complete_environment() -> dict[str, str]:
    return {
        "KAFKA_BOOTSTRAP_SERVERS": "localhost:19092",
        "CLICKHOUSE_HOST": "127.0.0.1",
        "CLICKHOUSE_HTTP_PORT": "18123",
        "CLICKHOUSE_DATABASE": "stock_market",
        "CLICKHOUSE_APP_USER": "stock_app",
        "CLICKHOUSE_APP_PASSWORD": uuid4().hex,
        "POSTGRES_HOST": "127.0.0.1",
        "POSTGRES_PORT": "15432",
        "POSTGRES_DATABASE": "stock_market",
        "POSTGRES_APP_USER": "stock_app",
        "POSTGRES_APP_PASSWORD": uuid4().hex,
    }


def test_settings_read_connection_values_from_environment() -> None:
    settings = IntegrationSettings.from_environment(complete_environment())

    assert settings.kafka_bootstrap_servers == (("localhost", 19092),)
    assert settings.clickhouse_host == "127.0.0.1"
    assert settings.clickhouse_port == 18123
    assert settings.postgres_host == "127.0.0.1"
    assert settings.postgres_port == 15432
    assert settings.kafka_servers_for_client == ["localhost:19092"]


def test_settings_use_local_stack_defaults_for_hosts_and_ports() -> None:
    environment = complete_environment()
    environment.pop("KAFKA_BOOTSTRAP_SERVERS")
    environment.pop("CLICKHOUSE_HOST")
    environment.pop("CLICKHOUSE_HTTP_PORT")
    environment.pop("POSTGRES_HOST")
    environment.pop("POSTGRES_PORT")

    settings = IntegrationSettings.from_environment(environment)

    assert settings.kafka_bootstrap_servers == (("localhost", 9092),)
    assert settings.clickhouse_host == "localhost"
    assert settings.clickhouse_port == 8123
    assert settings.postgres_host == "localhost"
    assert settings.postgres_port == 5432


def test_settings_require_application_credentials() -> None:
    environment = complete_environment()
    environment.pop("POSTGRES_APP_PASSWORD")

    with pytest.raises(
        IntegrationConfigurationError, match="POSTGRES_APP_PASSWORD"
    ):
        IntegrationSettings.from_environment(environment)


def test_settings_reject_invalid_ports_and_database_identifiers() -> None:
    invalid_port = complete_environment()
    invalid_port["POSTGRES_PORT"] = "70000"
    with pytest.raises(IntegrationConfigurationError, match="POSTGRES_PORT"):
        IntegrationSettings.from_environment(invalid_port)

    invalid_database = complete_environment()
    invalid_database["CLICKHOUSE_DATABASE"] = "stock-market"
    with pytest.raises(
        IntegrationConfigurationError, match="CLICKHOUSE_DATABASE"
    ):
        IntegrationSettings.from_environment(invalid_database)


def test_settings_do_not_include_passwords_in_repr() -> None:
    environment = complete_environment()
    clickhouse_password = environment["CLICKHOUSE_APP_PASSWORD"]
    postgres_password = environment["POSTGRES_APP_PASSWORD"]
    settings = IntegrationSettings.from_environment(environment)

    assert clickhouse_password not in repr(settings)
    assert postgres_password not in repr(settings)
