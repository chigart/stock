import asyncio
from datetime import datetime, timezone

import pytest
from pytest import FixtureRequest

from stock_market_platform.events import BarEvent, QuoteEvent
from stock_market_platform.providers.alpaca.client import _ManagedStockDataStream
from stock_market_platform.providers.alpaca.config import AlpacaSettings
from stock_market_platform.providers.alpaca.exceptions import (
    AlpacaAuthenticationError,
    AlpacaMessageError,
)
from stock_market_platform.providers.alpaca.mapper import (
    map_alpaca_message,
    map_unknown_alpaca_message,
)
from stock_market_platform.providers.alpaca.normalizer import (
    normalize_alpaca_message,
)

RECEIVED_AT = datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("fixture_name", "handler_kind", "message_type"),
    [
        ("alpaca_trade_payload", "trade", "trade"),
        ("alpaca_quote_payload", "quote", "quote"),
        ("alpaca_minute_bar_payload", "minute_bar", "minute_bar"),
        ("alpaca_updated_bar_payload", "updated_bar", "updated_bar"),
        (
            "alpaca_trade_correction_payload",
            "trade_correction",
            "trade_correction",
        ),
        (
            "alpaca_trade_cancellation_payload",
            "trade_cancel",
            "trade_cancellation",
        ),
    ],
)
def test_fixed_provider_fixtures_map_without_network(
    request: FixtureRequest,
    fixture_name: str,
    handler_kind: str,
    message_type: str,
) -> None:
    payload = request.getfixturevalue(fixture_name)
    message = map_alpaca_message(
        payload,
        handler_kind=handler_kind,  # type: ignore[arg-type]
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert message.message_type == message_type
    assert message.payload == payload
    assert message.symbol == "AAPL"
    assert message.provider_event_time == datetime.fromisoformat(
        "2026-01-02T15:30:00.123456+00:00"
    )


def test_quote_fixture_preserves_decimal_precision() -> None:
    payload = {
        "T": "q",
        "S": "AAPL",
        "bx": "Q",
        "bp": "150.120000001",
        "bs": 12,
        "ax": "P",
        "ap": "150.130000001",
        "as": 8,
        "t": "2026-01-02T15:30:00.123456Z",
    }
    message = map_alpaca_message(
        payload,
        handler_kind="quote",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    event = normalize_alpaca_message(message)

    assert isinstance(event, QuoteEvent)
    assert str(event.bid_price) == "150.120000001"
    assert str(event.ask_price) == "150.130000001"


def test_minute_bar_fixture_rejects_invalid_ohlc(
    alpaca_minute_bar_payload: dict[str, object],
) -> None:
    payload = {**alpaca_minute_bar_payload, "h": "150.10"}
    message = map_alpaca_message(
        payload,
        handler_kind="minute_bar",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    with pytest.raises(AlpacaMessageError, match="Invalid Alpaca minute_bar"):
        normalize_alpaca_message(message)


def test_unknown_fixture_is_raw_only(
    alpaca_unknown_message: dict[str, object],
) -> None:
    message = map_unknown_alpaca_message(
        alpaca_unknown_message,
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert message.message_type == "unknown:future"
    assert message.payload["provider_extension"] == {"preserved": True}
    assert normalize_alpaca_message(message) is None


def test_subscription_and_provider_error_fixtures_are_handled(
    alpaca_subscription_acknowledgement: dict[str, object],
    alpaca_provider_error: dict[str, object],
) -> None:
    stream = _ManagedStockDataStream(
        AlpacaSettings(api_key="test-key", secret_key="test-secret")
    )

    asyncio.run(stream._dispatch(alpaca_subscription_acknowledgement))
    assert stream.provider_failure is None

    asyncio.run(stream._dispatch(alpaca_provider_error))
    assert isinstance(stream.provider_failure, AlpacaAuthenticationError)


def test_minute_bar_fixture_normalizes_window_and_values(
    alpaca_minute_bar_payload: dict[str, object],
) -> None:
    message = map_alpaca_message(
        alpaca_minute_bar_payload,
        handler_kind="minute_bar",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    event = normalize_alpaca_message(message)

    assert isinstance(event, BarEvent)
    assert event.window_start == message.provider_event_time
    assert event.window_end.timestamp() - event.window_start.timestamp() == 60
    assert str(event.vwap) == "150.17"
    assert event.trade_count == 87
