import os
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

PROJECT_ROOT = Path(__file__).resolve().parents[4]

AlpacaFeed = Literal["iex", "sip", "delayed_sip", "boats", "overnight"]


class AlpacaConfigurationError(ValueError):
    """Raised when required Alpaca configuration is missing."""


class AlpacaSettings(BaseModel):
    model_config = ConfigDict(frozen=True, str_strip_whitespace=True)

    api_key: str = Field(min_length=1, repr=False)
    secret_key: str = Field(min_length=1, repr=False)
    feed: AlpacaFeed = "iex"
    symbols: tuple[str, ...] = ("AAPL", "MSFT", "NVDA")
    stream_mode: Literal["live"] = "live"
    max_symbols: int = Field(default=30, ge=1)
    connection_timeout_seconds: int = Field(default=10, ge=1, le=120)

    @field_validator("symbols", mode="before")
    @classmethod
    def parse_symbols(cls, value: str | Sequence[str]) -> tuple[str, ...]:
        if isinstance(value, str):
            symbols = value.split(",")
        elif isinstance(value, Sequence):
            symbols = value
        else:
            raise ValueError("symbols must be a comma-separated string or sequence")

        normalized = tuple(symbol.strip().upper() for symbol in symbols)
        if not normalized or any(not symbol for symbol in normalized):
            raise ValueError("symbols must contain at least one non-empty symbol")
        if any(
            re.fullmatch(r"[A-Z0-9][A-Z0-9.-]*", symbol) is None
            for symbol in normalized
        ):
            raise ValueError("symbols may contain only letters, digits, dots, and hyphens")
        if len(set(normalized)) != len(normalized):
            raise ValueError("symbols must not contain duplicates")
        return normalized

    @model_validator(mode="after")
    def validate_symbol_limit(self) -> "AlpacaSettings":
        if len(self.symbols) > self.max_symbols:
            raise ValueError(
                f"configured {len(self.symbols)} symbols exceeds "
                f"ALPACA_MAX_SYMBOLS ({self.max_symbols})"
            )
        return self


def load_alpaca_settings(
    environment: Mapping[str, str] | None = None,
) -> AlpacaSettings:
    dotenv_environment = {
        key: value
        for key, value in dotenv_values(PROJECT_ROOT / ".env").items()
        if value is not None
    }
    dotenv_environment.update(os.environ if environment is None else environment)

    missing = [
        variable
        for variable in ("ALPACA_API_KEY", "ALPACA_SECRET_KEY")
        if not dotenv_environment.get(variable, "").strip()
    ]
    if missing:
        names = " and ".join(missing)
        raise AlpacaConfigurationError(
            f"Missing required Alpaca credential(s): {names}. "
            "Set them in the project .env file or environment."
        )

    return AlpacaSettings.model_validate(
        {
            "api_key": dotenv_environment["ALPACA_API_KEY"],
            "secret_key": dotenv_environment["ALPACA_SECRET_KEY"],
            "feed": dotenv_environment.get("ALPACA_FEED", "iex").lower(),
            "symbols": dotenv_environment.get(
                "ALPACA_SYMBOLS", "AAPL,MSFT,NVDA"
            ),
            "stream_mode": dotenv_environment.get(
                "ALPACA_STREAM_MODE", "live"
            ).lower(),
            "max_symbols": dotenv_environment.get("ALPACA_MAX_SYMBOLS", "30"),
            "connection_timeout_seconds": dotenv_environment.get(
                "ALPACA_CONNECTION_TIMEOUT_SECONDS", "10"
            ),
        }
    )
