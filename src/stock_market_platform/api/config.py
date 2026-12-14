"""Environment-backed settings for the local simulation API."""

import os
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import URL

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class ClickHouseReadSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    host: str = Field(default="localhost", min_length=1)
    http_port: int = Field(default=8123, ge=1, le=65535)
    database: str = Field(default="market_data", min_length=1)
    username: str = Field(min_length=1)
    password: str = Field(min_length=1, repr=False)
    connect_timeout_seconds: int = Field(default=3, ge=1)
    send_receive_timeout_seconds: int = Field(default=10, ge=1)


def _validate_cors_origins(origins: tuple[str, ...]) -> tuple[str, ...]:
    unique_origins = tuple(dict.fromkeys(origin.strip().rstrip("/") for origin in origins))
    for origin in unique_origins:
        parsed = urlsplit(origin)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.netloc
            or parsed.path
            or parsed.query
            or parsed.fragment
            or "*" in parsed.netloc
        ):
            raise ValueError("CORS origins must be explicit HTTP(S) origins")
    return unique_origins


class ApiSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    postgres_host: str = "localhost"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_database: str = Field(min_length=1)
    postgres_user: str = Field(min_length=1)
    postgres_password: str = Field(min_length=1, repr=False)
    data_lake_root: Path = PROJECT_ROOT / "data" / "gold"
    token_ttl_seconds: int = Field(default=86_400, ge=300, le=2_592_000)
    clickhouse_read: ClickHouseReadSettings | None = None
    cors_allowed_origins: tuple[str, ...] = ()

    @field_validator("data_lake_root", mode="before")
    @classmethod
    def resolve_data_lake_root(cls, value: object) -> Path:
        if not isinstance(value, (str, Path)) or not str(value).strip():
            raise ValueError("data lake root must not be empty")
        path = Path(value).expanduser()
        resolved = path if path.is_absolute() else PROJECT_ROOT / path
        gold_root = resolved / "gold"
        return gold_root if (gold_root / "manifest.json").is_file() else resolved

    @field_validator("cors_allowed_origins")
    @classmethod
    def validate_cors_allowed_origins(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return _validate_cors_origins(value)

    @property
    def database_url(self) -> URL:
        return URL.create(
            "postgresql+psycopg",
            username=self.postgres_user,
            password=self.postgres_password,
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_database,
        )


def load_api_settings(
    environment: Mapping[str, str] | None = None,
) -> ApiSettings:
    values = {
        key: value
        for key, value in dotenv_values(PROJECT_ROOT / ".env").items()
        if value is not None
    }
    values.update(os.environ if environment is None else environment)
    clickhouse_user = values.get("CLICKHOUSE_API_USER")
    clickhouse_password = values.get("CLICKHOUSE_API_PASSWORD")
    if bool(clickhouse_user) != bool(clickhouse_password):
        raise ValueError(
            "CLICKHOUSE_API_USER and CLICKHOUSE_API_PASSWORD must both be set"
        )
    clickhouse_read = (
        {
            "host": values.get("CLICKHOUSE_HOST", "localhost"),
            "http_port": values.get("CLICKHOUSE_HTTP_PORT", "8123"),
            "database": values.get("CLICKHOUSE_DATABASE", "market_data"),
            "username": clickhouse_user,
            "password": clickhouse_password,
        }
        if clickhouse_user and clickhouse_password
        else None
    )
    cors_allowed_origins = _parse_cors_origins(
        values.get("CORS_ALLOWED_ORIGINS", "")
    )
    return ApiSettings.model_validate(
        {
            "postgres_host": values.get("POSTGRES_HOST", "localhost"),
            "postgres_port": values.get("POSTGRES_PORT", "5432"),
            "postgres_database": values.get("POSTGRES_DATABASE"),
            "postgres_user": values.get("POSTGRES_APP_USER"),
            "postgres_password": values.get("POSTGRES_APP_PASSWORD"),
            "data_lake_root": values.get("DATA_LAKE_ROOT", "data"),
            "token_ttl_seconds": values.get("API_TOKEN_TTL_SECONDS", "86400"),
            "clickhouse_read": clickhouse_read,
            "cors_allowed_origins": cors_allowed_origins,
        }
    )


def load_cors_allowed_origins() -> tuple[str, ...]:
    values = {
        key: value
        for key, value in dotenv_values(PROJECT_ROOT / ".env").items()
        if value is not None
    }
    values.update(os.environ)
    return _parse_cors_origins(values.get("CORS_ALLOWED_ORIGINS", ""))


def _parse_cors_origins(raw_origins: str) -> tuple[str, ...]:
    origins = tuple(
        origin.strip()
        for origin in raw_origins.split(",")
        if origin.strip()
    )
    return _validate_cors_origins(origins)
