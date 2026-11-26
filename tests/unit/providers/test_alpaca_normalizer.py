from datetime import datetime, timezone
from decimal import Decimal

import pytest

from stock_market_platform.events import BarEvent, QuoteEvent, TradeEvent
from stock_market_platform.providers.alpaca.exceptions import AlpacaMessageError
from stock_market_platform.providers.alpaca.mapper import (
    map_alpaca_message,
    map_unknown_alpaca_message,
)
from stock_market_platform.providers.alpaca.normalizer import (
    normalize_alpaca_message,
)

EVENT_TIME = "2026-01-02T15:30:00.123456Z"
RECEIVED_AT = datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc)


def _map(kind: str, payload: dict[str, object]):
    return map_alpaca_message(
        payload,
        handler_kind=kind,  # type: ignore[arg-type]
        feed="iex",
        received_at=RECEIVED_AT,
    )


def test_trade_normalization_preserves_decimal_precision_and_event_identity() -> None:
    message = _map(
        "trade",
        {
            "T": "t",
            "S": "aapl",
            "t": EVENT_TIME,
            "i": 123,
            "x": "D",
            "p": "10.000000000000000001",
            "s": 2,
            "c": ["@", "F"],
            "z": "C",
        },
    )

    first = normalize_alpaca_message(message)
    second = normalize_alpaca_message(
        message.model_copy(update={"received_at": RECEIVED_AT.replace(second=2)})
    )

    assert isinstance(first, TradeEvent)
    assert first.price == Decimal("10.000000000000000001")
    assert first.quantity == Decimal("2")
    assert first.trade_id == "123"
    assert first.exchange == "D"
    assert first.conditions == ["@", "F"]
    assert first.tape == "C"
    assert first.source == "alpaca"
    assert first.provider_feed == "iex"
    assert first.event_time == message.provider_event_time
    assert first.received_at == RECEIVED_AT
    assert second is not None
    assert first.event_id == second.event_id


def test_quote_normalization_keeps_separate_exchanges_and_decimal_values() -> None:
    message = _map(
        "quote",
        {
            "T": "q",
            "S": "AAPL",
            "t": EVENT_TIME,
            "bx": "BID",
            "bp": "100.25",
            "bs": 2,
            "ax": "ASK",
            "ap": "100.50",
            "as": 3,
            "c": ["R"],
        },
    )

    event = normalize_alpaca_message(message)

    assert isinstance(event, QuoteEvent)
    assert event.bid_price == Decimal("100.25")
    assert event.ask_price == Decimal("100.50")
    assert event.bid_size == Decimal("2")
    assert event.ask_size == Decimal("3")
    assert event.bid_exchange == "BID"
    assert event.ask_exchange == "ASK"
    assert event.conditions == ["R"]


def test_minute_bar_normalization_sets_window_end_and_optional_metadata() -> None:
    message = _map(
        "minute_bar",
        {
            "T": "b",
            "S": "AAPL",
            "t": EVENT_TIME,
            "o": "100.10",
            "h": "102.30",
            "l": "99.90",
            "c": "101.25",
            "v": 20,
            "vw": "100.75",
            "n": 14,
        },
    )

    event = normalize_alpaca_message(message)

    assert isinstance(event, BarEvent)
    assert event.interval == "1Min"
    assert event.window_start == message.provider_event_time
    assert event.window_end.timestamp() - event.window_start.timestamp() == 60
    assert event.event_time == event.window_end
    assert event.open == Decimal("100.10")
    assert event.volume == Decimal("20")
    assert event.vwap == Decimal("100.75")
    assert event.trade_count == 14


@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        (
            "trade",
            {
                "T": "t",
                "S": "AAPL",
                "t": EVENT_TIME,
                "i": 1,
                "x": "D",
                "p": "NaN",
                "s": 2,
            },
        ),
        (
            "quote",
            {
                "T": "q",
                "S": "AAPL",
                "t": EVENT_TIME,
                "bx": "B",
                "bp": 10,
                "bs": 1,
                "ax": "A",
                "ap": 9,
                "as": 1,
            },
        ),
    ],
)
def test_invalid_canonical_data_is_rejected(
    kind: str, payload: dict[str, object]
) -> None:
    with pytest.raises(AlpacaMessageError):
        normalize_alpaca_message(_map(kind, payload))


@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        (
            "updated_bar",
            {
                "T": "u",
                "S": "AAPL",
                "t": EVENT_TIME,
                "o": 10,
                "h": 12,
                "l": 9,
                "c": 11,
                "v": 20,
            },
        ),
        (
            "trade_correction",
            {"T": "c", "S": "AAPL", "t": EVENT_TIME, "oi": 1, "ci": 2},
        ),
        (
            "trade_cancel",
            {"T": "x", "S": "AAPL", "t": EVENT_TIME, "i": 1, "a": "C"},
        ),
    ],
)
def test_updates_and_trade_adjustments_are_raw_only(
    kind: str, payload: dict[str, object]
) -> None:
    assert normalize_alpaca_message(_map(kind, payload)) is None


def test_unknown_market_messages_remain_raw_only() -> None:
    message = map_unknown_alpaca_message(
        {"T": "future", "S": "AAPL", "t": EVENT_TIME, "new_field": 1},
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert message.message_type == "unknown:future"
    assert message.payload["new_field"] == 1
    assert normalize_alpaca_message(message) is None


def test_test_stream_messages_are_never_normalized_as_market_events() -> None:
    message = _map(
        "trade",
        {
            "T": "t",
            "S": "FAKEPACA",
            "t": EVENT_TIME,
            "i": 1,
            "x": "D",
            "p": 10,
            "s": 2,
        },
    ).model_copy(update={"stream_mode": "test"})

    assert normalize_alpaca_message(message) is None
