"""Configuration for the local data-engineering dashboard API."""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, field_validator

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_IDENTIFIER_CHARACTERS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"
)


class DashboardSettings(BaseModel):
    model_config = ConfigDict(frozen=True, str_strip_whitespace=True)

    prometheus_url: str = "http://prometheus:9090"
    airflow_url: str = "http://airflow-api-server:8080"
    airflow_username: str = ""
    airflow_password: str = Field(default="", repr=False)
    clickhouse_host: str = "clickhouse"
    clickhouse_http_port: int = Field(default=8123, ge=1, le=65535)
    clickhouse_database: str = "market_data"
    clickhouse_username: str = "stock_dashboard"
    clickhouse_password: str = Field(default="", repr=False)
    kafka_bootstrap_servers: str = "kafka:9092"
    alpaca_api_key: str = Field(default="", repr=False)
    alpaca_secret_key: str = Field(default="", repr=False)
    alpaca_stream_mode: Literal["live", "test"] = "live"
    alpaca_symbols: str = "AAPL,MSFT,NVDA"
    alpaca_channels: str = "trades,quotes,bars"
    request_timeout_seconds: float = Field(default=3, gt=0, le=30)
    max_market_events: int = Field(default=100, ge=1, le=500)
    max_raw_events: int = Field(default=50, ge=1, le=200)

    @field_validator("prometheus_url", "airflow_url")
    @classmethod
    def validate_service_url(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError("service URL must use HTTP or HTTPS")
        return value.rstrip("/")

    @field_validator("clickhouse_database")
    @classmethod
    def validate_database_identifier(cls, value: str) -> str:
        if (
            not value
            or value[0].isdigit()
            or any(character not in _IDENTIFIER_CHARACTERS for character in value)
        ):
            raise ValueError("ClickHouse database must be a simple SQL identifier")
        return value


def load_dashboard_settings(
    environment: Mapping[str, str] | None = None,
) -> DashboardSettings:
    values = {
        key: value
        for key, value in dotenv_values(_PROJECT_ROOT / ".env").items()
        if value is not None
    }
    values.update(os.environ if environment is None else environment)
    return DashboardSettings.model_validate(
        {
            "prometheus_url": values.get(
                "DASHBOARD_PROMETHEUS_URL", "http://prometheus:9090"
            ),
            "airflow_url": values.get(
                "DASHBOARD_AIRFLOW_URL", "http://airflow-api-server:8080"
            ),
            "airflow_username": values.get("AIRFLOW_ADMIN_USER", ""),
            "airflow_password": values.get("AIRFLOW_ADMIN_PASSWORD", ""),
            "clickhouse_host": values.get("CLICKHOUSE_HOST", "clickhouse"),
            "clickhouse_http_port": values.get("CLICKHOUSE_HTTP_PORT", "8123"),
            "clickhouse_database": values.get(
                "CLICKHOUSE_DATABASE", "market_data"
            ),
            "clickhouse_username": values.get(
                "CLICKHOUSE_DASHBOARD_USER", "stock_dashboard"
            ),
            "clickhouse_password": values.get("CLICKHOUSE_DASHBOARD_PASSWORD", ""),
            "kafka_bootstrap_servers": values.get(
                "KAFKA_INTERNAL_BOOTSTRAP_SERVERS", "kafka:9092"
            ),
            "alpaca_api_key": values.get("ALPACA_API_KEY", ""),
            "alpaca_secret_key": values.get("ALPACA_SECRET_KEY", ""),
            "alpaca_stream_mode": values.get("ALPACA_STREAM_MODE", "live"),
            "alpaca_symbols": values.get("ALPACA_SYMBOLS", "AAPL,MSFT,NVDA"),
            "alpaca_channels": values.get(
                "ALPACA_CHANNELS", "trades,quotes,bars"
            ),
            "request_timeout_seconds": values.get(
                "DASHBOARD_REQUEST_TIMEOUT_SECONDS", "3"
            ),
            "max_market_events": values.get("DASHBOARD_MAX_MARKET_EVENTS", "100"),
            "max_raw_events": values.get("DASHBOARD_MAX_RAW_EVENTS", "50"),
        }
    )
