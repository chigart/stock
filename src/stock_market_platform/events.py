"""Market event contracts and JSON serialization."""

import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Annotated, Literal, TypeAlias
from uuid import UUID, uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    field_validator,
    model_validator,
)

EventType: TypeAlias = Literal["trade", "quote", "bar"]
SCHEMA_VERSION = 2


class MarketEventBase(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: UUID = Field(default_factory=uuid4)
    schema_version: Literal[2] = SCHEMA_VERSION
    source: Literal["synthetic", "alpaca"] = "synthetic"
    provider_feed: str | None = Field(default=None, min_length=1)
    event_time: AwareDatetime
    received_at: AwareDatetime | None = None
    symbol: str = Field(min_length=1)

    @field_validator("event_time", "received_at")
    @classmethod
    def normalize_timestamps(cls, value: datetime | None) -> datetime | None:
        return value.astimezone(timezone.utc) if value is not None else None


class TradeEvent(MarketEventBase):
    event_type: Literal["trade"] = "trade"

    trade_id: str = Field(min_length=1)
    price: Decimal = Field(gt=0)
    quantity: Decimal = Field(gt=0)
    exchange: str
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    conditions: list[str] | None = None
    tape: str | None = None


class QuoteEvent(MarketEventBase):
    event_type: Literal["quote"] = "quote"

    bid_price: Decimal = Field(gt=0)
    ask_price: Decimal = Field(gt=0)
    bid_size: Decimal = Field(ge=0)
    ask_size: Decimal = Field(ge=0)
    bid_exchange: str
    ask_exchange: str
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    conditions: list[str] | None = None
    tape: str | None = None

    @model_validator(mode="after")
    def ask_not_below_bid(self) -> "QuoteEvent":
        if self.ask_price < self.bid_price:
            raise ValueError("ask_price cannot be below bid_price")
        return self


class BarEvent(MarketEventBase):
    event_type: Literal["bar"] = "bar"

    interval: str = Field(min_length=1)
    window_start: AwareDatetime
    window_end: AwareDatetime
    open: Decimal = Field(gt=0)
    high: Decimal = Field(gt=0)
    low: Decimal = Field(gt=0)
    close: Decimal = Field(gt=0)
    volume: Decimal = Field(ge=0)
    vwap: Decimal | None = Field(default=None, gt=0)
    trade_count: int | None = Field(default=None, ge=0)

    @field_validator("window_start", "window_end")
    @classmethod
    def normalize_window_time(cls, value: datetime) -> datetime:
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_bar(self) -> "BarEvent":
        if self.window_end <= self.window_start:
            raise ValueError("window_end must be later than window_start")
        if self.event_time != self.window_end:
            raise ValueError("event_time must match window_end")
        if self.high < max(self.open, self.close):
            raise ValueError("high must be greater than or equal to open and close")
        if self.low > min(self.open, self.close):
            raise ValueError("low must be less than or equal to open and close")
        if self.high < self.low:
            raise ValueError("high must not be below low")
        return self


MarketEvent: TypeAlias = Annotated[
    TradeEvent | QuoteEvent | BarEvent,
    Field(discriminator="event_type"),
]
_MARKET_EVENT_ADAPTER = TypeAdapter(MarketEvent)


def _parse_event_data(payload: bytes) -> dict[str, object]:
    try:
        event_data = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Invalid event JSON") from error

    if not isinstance(event_data, dict):
        raise ValueError("Event JSON must be an object")
    return event_data


def get_event_type(payload: bytes) -> EventType:
    event_type = _parse_event_data(payload).get("event_type")
    if event_type not in ("trade", "quote", "bar"):
        raise ValueError(f"Unsupported event type: {event_type!r}")
    return event_type


def validate_schema_version(payload: bytes) -> None:
    version = _parse_event_data(payload).get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise ValueError(f"Unsupported schema version: {version!r}")


def serialize_event(event: MarketEvent) -> bytes:
    validated_event = _MARKET_EVENT_ADAPTER.validate_python(event)
    return json.dumps(
        validated_event.model_dump(mode="json", exclude_none=True),
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def deserialize_event(payload: bytes) -> MarketEvent:
    event_data = _parse_event_data(payload)
    event_type = event_data.get("event_type")
    if event_type not in ("trade", "quote", "bar"):
        raise ValueError(f"Unsupported event type: {event_type!r}")

    version = event_data.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise ValueError(f"Unsupported schema version: {version!r}")

    return _MARKET_EVENT_ADAPTER.validate_python(event_data)
