"""Raw Alpaca provider message envelope and JSON codec."""

import json
from datetime import datetime, timezone
from typing import Literal, TypeAlias

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from stock_market_platform.providers.alpaca.config import AlpacaFeed

AlpacaMessageType: TypeAlias = Literal[
    "trade",
    "quote",
    "minute_bar",
    "updated_bar",
    "trade_correction",
    "trade_cancellation",
    "trade_cancel_error",
]


class RawProviderMessage(BaseModel):
    """Provider metadata surrounding the unchanged Alpaca message payload."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    provider: Literal["alpaca"]
    feed: AlpacaFeed
    message_type: str = Field(min_length=1)
    symbol: str = Field(min_length=1)
    provider_event_time: AwareDatetime
    received_at: AwareDatetime
    payload: dict[str, object]

    @field_validator("provider_event_time", "received_at")
    @classmethod
    def normalize_timestamps(cls, value: datetime) -> datetime:
        return value.astimezone(timezone.utc)


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON numeric constant: {value}")


def serialize_raw_message(message: RawProviderMessage) -> bytes:
    validated_message = RawProviderMessage.model_validate(message)
    try:
        return json.dumps(
            validated_message.model_dump(mode="json"),
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise ValueError("Raw provider message is not JSON serializable") from error


def deserialize_raw_message(payload: bytes) -> RawProviderMessage:
    try:
        message_data = json.loads(payload, parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise ValueError("Invalid raw provider message JSON") from error

    if not isinstance(message_data, dict):
        raise ValueError("Raw provider message JSON must be an object")
    return RawProviderMessage.model_validate(message_data)
