"""Convert supported Alpaca messages to canonical market events."""

import json
import logging
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import ValidationError

from stock_market_platform.events import BarEvent, MarketEvent, QuoteEvent, TradeEvent
from stock_market_platform.providers.alpaca.exceptions import AlpacaMessageError
from stock_market_platform.providers.alpaca.raw import RawProviderMessage

logger = logging.getLogger(__name__)


def _decimal(payload: dict[str, object], field: str) -> Decimal:
    value = payload.get(field)
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise AlpacaMessageError(
            f"Alpaca message field {field!r} must be a numeric value"
        )
    try:
        result = Decimal(str(value))
    except InvalidOperation as error:
        raise AlpacaMessageError(
            f"Alpaca message field {field!r} is not a valid decimal"
        ) from error
    if not result.is_finite():
        raise AlpacaMessageError(f"Alpaca message field {field!r} must be finite")
    return result


def _required_text(payload: dict[str, object], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        raise AlpacaMessageError(
            f"Alpaca message field {field!r} must be a non-empty string"
        )
    return value


def _optional_text(payload: dict[str, object], field: str) -> str | None:
    value = payload.get(field)
    if value is None:
        return None
    if not isinstance(value, str):
        raise AlpacaMessageError(f"Alpaca message field {field!r} must be a string")
    return value


def _conditions(payload: dict[str, object]) -> list[str] | None:
    value = payload.get("c")
    if value is None:
        return None
    if not isinstance(value, list) or not all(
        isinstance(condition, str) for condition in value
    ):
        raise AlpacaMessageError("Alpaca message field 'c' must be a string list")
    return value


def _trade_id(message: RawProviderMessage) -> str:
    value = message.payload.get("i")
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise AlpacaMessageError("Alpaca trade ID must be an integer or string")
    result = str(value)
    if not result:
        raise AlpacaMessageError("Alpaca trade ID must not be empty")
    return result


def _event_id(message: RawProviderMessage) -> UUID:
    if message.message_type == "trade":
        identity = f"{message.feed}:{message.symbol}:trade:{_trade_id(message)}"
    elif message.message_type == "minute_bar":
        identity = (
            f"{message.feed}:{message.symbol}:minute_bar:"
            f"{message.provider_event_time.isoformat()}"
        )
    else:
        identity = (
            f"{message.feed}:{message.symbol}:{message.message_type}:"
            f"{message.provider_event_time.isoformat()}:"
            f"{json.dumps(message.payload, sort_keys=True, separators=(',', ':'))}"
        )
    return uuid5(NAMESPACE_URL, f"stock-market-platform:alpaca:{identity}")


def _normalize_trade(message: RawProviderMessage) -> TradeEvent:
    payload = message.payload
    return TradeEvent(
        event_id=_event_id(message),
        source="alpaca",
        provider_feed=message.feed,
        event_time=message.provider_event_time,
        received_at=message.received_at,
        symbol=message.symbol,
        trade_id=_trade_id(message),
        price=_decimal(payload, "p"),
        quantity=_decimal(payload, "s"),
        exchange=_required_text(payload, "x"),
        conditions=_conditions(payload),
        tape=_optional_text(payload, "z"),
    )


def _normalize_quote(message: RawProviderMessage) -> QuoteEvent:
    payload = message.payload
    return QuoteEvent(
        event_id=_event_id(message),
        source="alpaca",
        provider_feed=message.feed,
        event_time=message.provider_event_time,
        received_at=message.received_at,
        symbol=message.symbol,
        bid_price=_decimal(payload, "bp"),
        ask_price=_decimal(payload, "ap"),
        bid_size=_decimal(payload, "bs"),
        ask_size=_decimal(payload, "as"),
        bid_exchange=_required_text(payload, "bx"),
        ask_exchange=_required_text(payload, "ax"),
        conditions=_conditions(payload),
        tape=_optional_text(payload, "z"),
    )


def _normalize_bar(message: RawProviderMessage) -> BarEvent:
    payload = message.payload
    window_start = message.provider_event_time
    window_end = window_start + timedelta(minutes=1)
    trade_count = payload.get("n")
    if trade_count is not None and (
        isinstance(trade_count, bool) or not isinstance(trade_count, int)
    ):
        raise AlpacaMessageError("Alpaca message field 'n' must be an integer")

    return BarEvent(
        event_id=_event_id(message),
        source="alpaca",
        provider_feed=message.feed,
        event_time=window_end,
        received_at=message.received_at,
        symbol=message.symbol,
        interval="1Min",
        window_start=window_start,
        window_end=window_end,
        open=_decimal(payload, "o"),
        high=_decimal(payload, "h"),
        low=_decimal(payload, "l"),
        close=_decimal(payload, "c"),
        volume=_decimal(payload, "v"),
        vwap=_decimal(payload, "vw") if payload.get("vw") is not None else None,
        trade_count=trade_count,
    )


def normalize_alpaca_message(
    message: RawProviderMessage,
) -> MarketEvent | None:
    """Normalize supported data, leaving revisions and unknown types raw-only."""
    if message.stream_mode == "test":
        logger.info(
            "Alpaca test-stream message retained as raw only",
            extra={"message_type": message.message_type, "symbol": message.symbol},
        )
        return None

    normalizers = {
        "trade": _normalize_trade,
        "quote": _normalize_quote,
        "minute_bar": _normalize_bar,
    }
    normalizer = normalizers.get(message.message_type)
    if normalizer is not None:
        try:
            return normalizer(message)
        except ValidationError as error:
            logger.exception(
                "Alpaca message failed canonical event validation",
                extra={
                    "message_type": message.message_type,
                    "symbol": message.symbol,
                },
            )
            raise AlpacaMessageError(
                f"Invalid Alpaca {message.message_type} message"
            ) from error

    _log_raw_only_message(message)
    return None


def _log_raw_only_message(message: RawProviderMessage) -> None:
    payload = message.payload
    if message.message_type == "updated_bar":
        logger.info(
            "Alpaca updated bar preserved as raw",
            extra={
                "symbol": message.symbol,
                "bar_timestamp": message.provider_event_time.isoformat(),
            },
        )
    elif message.message_type == "trade_correction":
        logger.info(
            "Alpaca trade correction preserved as raw",
            extra={
                "symbol": message.symbol,
                "original_trade_id": payload.get("oi"),
                "corrected_trade_id": payload.get("ci"),
            },
        )
    elif message.message_type in {"trade_cancellation", "trade_cancel_error"}:
        logger.info(
            "Alpaca trade cancellation or error preserved as raw",
            extra={
                "symbol": message.symbol,
                "trade_id": payload.get("i"),
                "action": payload.get("a"),
            },
        )
    else:
        logger.warning(
            "Unknown Alpaca market-data message preserved as raw",
            extra={
                "symbol": message.symbol,
                "message_type": message.message_type,
            },
        )
