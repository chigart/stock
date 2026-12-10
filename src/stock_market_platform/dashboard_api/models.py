"""Validated dashboard operation request models."""

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

_SYMBOL_PATTERN = re.compile(r"^[A-Z0-9][A-Z0-9.-]*$")
_CHANNELS = frozenset({"trades", "quotes", "bars"})


class StreamStartRequest(BaseModel):
    model_config = ConfigDict(frozen=True)

    stream_mode: Literal["live", "test"] = "live"
    symbols: tuple[str, ...] | None = None
    channels: tuple[Literal["trades", "quotes", "bars"], ...] | None = None

    @field_validator("symbols", mode="before")
    @classmethod
    def normalize_symbols(cls, value: object) -> object:
        if value is None:
            return None
        if isinstance(value, str):
            values = value.split(",")
        elif isinstance(value, (list, tuple)):
            values = value
        else:
            raise ValueError("symbols must be a list of symbol strings")
        if any(not isinstance(item, str) for item in values):
            raise ValueError("symbols must contain strings")
        normalized = tuple(
            item.strip().upper() for item in values if isinstance(item, str)
        )
        if (
            not normalized
            or any(not _SYMBOL_PATTERN.fullmatch(item) for item in normalized)
            or len(set(normalized)) != len(normalized)
            or len(normalized) > 30
        ):
            raise ValueError("symbols must be valid, unique, and limited to 30")
        return normalized

    @field_validator("channels", mode="before")
    @classmethod
    def normalize_channels(cls, value: object) -> object:
        if value is None:
            return None
        if isinstance(value, str):
            values = value.split(",")
        elif isinstance(value, (list, tuple)):
            values = value
        else:
            raise ValueError("channels must be a list of channel names")
        if any(not isinstance(item, str) for item in values):
            raise ValueError("channels must contain strings")
        normalized = tuple(
            item.strip().lower() for item in values if isinstance(item, str)
        )
        if (
            not normalized
            or len(set(normalized)) != len(normalized)
            or any(item not in _CHANNELS for item in normalized)
        ):
            raise ValueError("channels must be unique trades, quotes, or bars")
        return normalized

    @model_validator(mode="after")
    def validate_test_symbols(self) -> "StreamStartRequest":
        if self.stream_mode == "test" and self.symbols not in (
            None,
            ("FAKEPACA",),
        ):
            raise ValueError("test stream mode supports only FAKEPACA")
        return self
