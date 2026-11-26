"""Fixed Alpaca WebSocket payloads for tests; no provider connection is used."""

import pytest

EVENT_TIME = "2026-01-02T15:30:00.123456Z"


@pytest.fixture
def alpaca_trade_payload() -> dict[str, object]:
    return {
        "T": "t",
        "S": "AAPL",
        "i": 123456789,
        "x": "D",
        "p": "150.125",
        "s": 10,
        "c": ["@", "F"],
        "z": "C",
        "t": EVENT_TIME,
    }


@pytest.fixture
def alpaca_quote_payload() -> dict[str, object]:
    return {
        "T": "q",
        "S": "AAPL",
        "bx": "Q",
        "bp": "150.120000001",
        "bs": 12,
        "ax": "P",
        "ap": "150.130000001",
        "as": 8,
        "c": ["R"],
        "t": EVENT_TIME,
    }


@pytest.fixture
def alpaca_minute_bar_payload() -> dict[str, object]:
    return {
        "T": "b",
        "S": "AAPL",
        "o": "150.10",
        "h": "150.30",
        "l": "150.00",
        "c": "150.20",
        "v": 4200,
        "vw": "150.17",
        "n": 87,
        "t": EVENT_TIME,
    }


@pytest.fixture
def alpaca_updated_bar_payload(
    alpaca_minute_bar_payload: dict[str, object],
) -> dict[str, object]:
    return {**alpaca_minute_bar_payload, "T": "u", "v": 4210}


@pytest.fixture
def alpaca_trade_correction_payload() -> dict[str, object]:
    return {
        "T": "c",
        "S": "AAPL",
        "x": "D",
        "oi": 123456789,
        "op": "150.125",
        "os": 10,
        "oc": ["@", "F"],
        "oz": "C",
        "ci": 123456790,
        "cp": "150.130",
        "cs": 10,
        "cc": ["@", "F"],
        "cz": "C",
        "t": EVENT_TIME,
    }


@pytest.fixture
def alpaca_trade_cancellation_payload() -> dict[str, object]:
    return {
        "T": "x",
        "S": "AAPL",
        "i": 123456789,
        "x": "D",
        "p": "150.125",
        "s": 10,
        "a": "C",
        "t": EVENT_TIME,
    }


@pytest.fixture
def alpaca_subscription_acknowledgement() -> dict[str, object]:
    symbols = ["AAPL", "MSFT", "NVDA"]
    return {
        "T": "subscription",
        "trades": symbols,
        "quotes": symbols,
        "bars": symbols,
        "updatedBars": symbols,
        "corrections": symbols,
        "cancelErrors": symbols,
    }


@pytest.fixture
def alpaca_provider_error() -> dict[str, object]:
    return {"T": "error", "code": 401, "msg": "not authenticated"}


@pytest.fixture
def alpaca_unknown_message() -> dict[str, object]:
    return {
        "T": "future",
        "S": "AAPL",
        "t": EVENT_TIME,
        "sequence": 9001,
        "provider_extension": {"preserved": True},
    }
