from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Literal, TypeAlias

from stock_market_platform.providers.alpaca.config import (
    AlpacaFeed,
    AlpacaStreamMode,
)
from stock_market_platform.providers.alpaca.exceptions import AlpacaMessageError
from stock_market_platform.providers.alpaca.raw import (
    AlpacaMessageType,
    RawProviderMessage,
)

AlpacaProviderMessage = RawProviderMessage

AlpacaHandlerKind: TypeAlias = Literal[
    "trade",
    "quote",
    "minute_bar",
    "updated_bar",
    "trade_correction",
    "trade_cancel",
]
_HANDLER_CODES: dict[AlpacaHandlerKind, str] = {
    "trade": "t",
    "quote": "q",
    "minute_bar": "b",
    "updated_bar": "u",
    "trade_correction": "c",
    "trade_cancel": "x",
}
_MESSAGE_TYPES: dict[AlpacaHandlerKind, AlpacaMessageType] = {
    "trade": "trade",
    "quote": "quote",
    "minute_bar": "minute_bar",
    "updated_bar": "updated_bar",
    "trade_correction": "trade_correction",
    "trade_cancel": "trade_cancellation",
}
_REQUIRED_FIELDS: dict[AlpacaMessageType, frozenset[str]] = {
    "trade": frozenset({"T", "S", "t", "i", "x", "p", "s"}),
    "quote": frozenset({"T", "S", "t", "bx", "bp", "bs", "ax", "ap", "as"}),
    "minute_bar": frozenset({"T", "S", "t", "o", "h", "l", "c", "v"}),
    "updated_bar": frozenset({"T", "S", "t", "o", "h", "l", "c", "v"}),
    "trade_correction": frozenset({"T", "S", "t", "oi", "ci"}),
    "trade_cancellation": frozenset({"T", "S", "t", "i", "a"}),
    "trade_cancel_error": frozenset({"T", "S", "t", "i", "a"}),
}


def _utc_datetime(value: object, field_name: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise AlpacaMessageError(
                f"Alpaca message field {field_name!r} is not a valid timestamp"
            ) from error
    else:
        to_datetime = getattr(value, "to_datetime", None)
        if not callable(to_datetime):
            raise AlpacaMessageError(
                f"Alpaca message field {field_name!r} must be a timestamp"
            )
        try:
            parsed = to_datetime()
        except (OverflowError, OSError, ValueError) as error:
            raise AlpacaMessageError(
                f"Alpaca message field {field_name!r} is not a valid timestamp"
            ) from error
        if not isinstance(parsed, datetime):
            raise AlpacaMessageError(
                f"Alpaca message field {field_name!r} must be a timestamp"
            )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise AlpacaMessageError(
            f"Alpaca message field {field_name!r} must include a timezone"
        )
    return parsed.astimezone(timezone.utc)


def _is_timestamp(value: object) -> bool:
    return isinstance(value, (str, datetime)) or callable(
        getattr(value, "to_datetime", None)
    )


def map_alpaca_message(
    payload: Mapping[str, object],
    *,
    handler_kind: AlpacaHandlerKind,
    feed: AlpacaFeed,
    received_at: datetime,
    stream_mode: AlpacaStreamMode = "live",
) -> AlpacaProviderMessage:
    """Validate a raw SDK message and add provider and receipt metadata."""
    expected_code = _HANDLER_CODES[handler_kind]
    if payload.get("T") != expected_code:
        raise AlpacaMessageError(
            f"Expected Alpaca {handler_kind} message code {expected_code!r}"
        )

    message_type = _MESSAGE_TYPES[handler_kind]
    if handler_kind == "trade_cancel":
        action = payload.get("a")
        if action == "E":
            message_type = "trade_cancel_error"
        elif action != "C":
            raise AlpacaMessageError("Alpaca trade cancel action must be 'C' or 'E'")

    missing_fields = {
        field
        for field in _REQUIRED_FIELDS[message_type]
        if field not in payload or payload[field] is None
    }
    if missing_fields:
        missing = ", ".join(sorted(missing_fields))
        raise AlpacaMessageError(
            f"Alpaca {message_type} message is missing required fields: {missing}"
        )

    symbol = payload.get("S")
    if not isinstance(symbol, str) or not symbol.strip():
        raise AlpacaMessageError(f"Alpaca {message_type} message has an invalid symbol")
    if any(not isinstance(field, str) for field in payload):
        raise AlpacaMessageError(
            f"Alpaca {message_type} message contains a non-string field name"
        )

    if received_at.tzinfo is None or received_at.utcoffset() is None:
        raise AlpacaMessageError("received_at must include a timezone")

    provider_event_time = _utc_datetime(payload["t"], "t")
    return RawProviderMessage(
        provider="alpaca",
        feed=feed,
        stream_mode=stream_mode,
        message_type=message_type,
        symbol=symbol.strip().upper(),
        provider_event_time=provider_event_time,
        received_at=received_at.astimezone(timezone.utc),
        payload=dict(payload),
    )


def is_unknown_market_data_message(payload: Mapping[str, object]) -> bool:
    message_type = payload.get("T")
    symbol = payload.get("S")
    timestamp = payload.get("t")
    return (
        isinstance(message_type, str)
        and message_type not in _HANDLER_CODES.values()
        and isinstance(symbol, str)
        and bool(symbol.strip())
        and _is_timestamp(timestamp)
    )


def map_unknown_alpaca_message(
    payload: Mapping[str, object],
    *,
    feed: AlpacaFeed,
    received_at: datetime,
    stream_mode: AlpacaStreamMode = "live",
) -> AlpacaProviderMessage:
    """Envelope an unrecognized market-data message without interpreting it."""
    if not is_unknown_market_data_message(payload):
        raise AlpacaMessageError(
            "Unknown Alpaca message does not contain market event fields"
        )
    if any(not isinstance(field, str) for field in payload):
        raise AlpacaMessageError("Alpaca message contains a non-string field name")
    if received_at.tzinfo is None or received_at.utcoffset() is None:
        raise AlpacaMessageError("received_at must include a timezone")

    symbol = payload["S"]
    message_type = payload["T"]
    timestamp = payload["t"]
    assert isinstance(symbol, str)
    assert isinstance(message_type, str)
    provider_event_time = _utc_datetime(timestamp, "t")

    return RawProviderMessage(
        provider="alpaca",
        feed=feed,
        stream_mode=stream_mode,
        message_type=f"unknown:{message_type}",
        symbol=symbol.strip().upper(),
        provider_event_time=provider_event_time,
        received_at=received_at.astimezone(timezone.utc),
        payload=dict(payload),
    )
