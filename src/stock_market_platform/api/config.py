"""Environment-backed settings for the local simulation API."""

import os
from collections.abc import Mapping
from pathlib import Path

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import URL

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class ApiSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    postgres_host: str = "localhost"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_database: str = Field(min_length=1)
    postgres_user: str = Field(min_length=1)
    postgres_password: str = Field(min_length=1, repr=False)
    data_lake_root: Path = PROJECT_ROOT / "data"
    token_ttl_seconds: int = Field(default=86_400, ge=300, le=2_592_000)

    @field_validator("data_lake_root", mode="before")
    @classmethod
    def resolve_data_lake_root(cls, value: object) -> Path:
        if not isinstance(value, (str, Path)) or not str(value).strip():
            raise ValueError("data lake root must not be empty")
        path = Path(value).expanduser()
        return path if path.is_absolute() else PROJECT_ROOT / path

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
    return ApiSettings.model_validate(
        {
            "postgres_host": values.get("POSTGRES_HOST", "localhost"),
            "postgres_port": values.get("POSTGRES_PORT", "5432"),
            "postgres_database": values.get("POSTGRES_DATABASE"),
            "postgres_user": values.get("POSTGRES_APP_USER"),
            "postgres_password": values.get("POSTGRES_APP_PASSWORD"),
            "data_lake_root": values.get("DATA_LAKE_ROOT", "data"),
            "token_ttl_seconds": values.get("API_TOKEN_TTL_SECONDS", "86400"),
        }
    )
