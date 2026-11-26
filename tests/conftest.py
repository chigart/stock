import pytest

from tests.infrastructure.config import (
    IntegrationConfigurationError,
    IntegrationSettings,
    load_settings,
)

pytest_plugins = ("tests.fixtures.alpaca_messages",)


@pytest.fixture(scope="session")
def integration_settings() -> IntegrationSettings:
    try:
        return load_settings()
    except IntegrationConfigurationError as exc:
        pytest.exit(f"Integration test configuration error: {exc}", returncode=4)
