import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest
from pydantic import ValidationError

from stock_market_platform.events import (
    BarEvent,
    MarketEvent,
    QuoteEvent,
    TradeEvent,
    deserialize_event,
    get_event_type,
    serialize_event,
    validate_schema_version,
)

EVENT_TIME = datetime(2026, 1, 2, 15, 30, tzinfo=timezone.utc)


def make_trade(**overrides: object) -> TradeEvent:
    values: dict[str, object] = {
        "event_time": EVENT_TIME,
        "symbol": "AAPL",
        "trade_id": "trade-1",
        "price": Decimal("123.4500"),
        "quantity": Decimal("2.50"),
        "exchange": "XNAS",
        "currency": "USD",
    }
    values.update(overrides)
    return TradeEvent.model_validate(values)


def test_common_fields_are_generated_explicit_and_utc() -> None:
    first = make_trade()
    second = make_trade()

    assert first.event_id != second.event_id
    assert isinstance(first.event_id, UUID)
    assert first.event_type == "trade"
    assert first.schema_version == 2
    assert first.source == "synthetic"
    assert first.event_time.utcoffset() == timedelta(0)


def test_common_fields_reject_invalid_values_and_extra_fields() -> None:
    for overrides in (
        {"event_id": "not-a-uuid"},
        {"event_type": "quote"},
        {"schema_version": 1},
        {"source": "exchange"},
    ):
        with pytest.raises(ValidationError):
            make_trade(**overrides)

    with pytest.raises(ValidationError, match="extra"):
        TradeEvent.model_validate(
            {
                "event_time": EVENT_TIME,
                "symbol": "AAPL",
                "trade_id": "trade-1",
                "price": Decimal("100"),
                "quantity": Decimal("2"),
                "exchange": "XNAS",
                "currency": "USD",
                "unexpected": "value",
            }
        )


def test_event_time_is_normalized_to_utc() -> None:
    event_time = datetime.fromisoformat("2026-01-02T20:30:00+05:00")

    assert make_trade(event_time=event_time).event_time == EVENT_TIME


@pytest.mark.parametrize(
    ("overrides", "field"),
    [
        ({"symbol": "   "}, "symbol"),
        ({"trade_id": ""}, "trade_id"),
        ({"price": Decimal("0")}, "price"),
        ({"price": Decimal("-1")}, "price"),
        ({"quantity": Decimal("0")}, "quantity"),
        ({"currency": "usd"}, "currency"),
        ({"currency": "US"}, "currency"),
    ],
)
def test_invalid_trades_fail_validation(
    overrides: dict[str, object], field: str
) -> None:
    with pytest.raises(ValidationError, match=field):
        make_trade(**overrides)


@pytest.mark.parametrize(
    "overrides",
    [
        {"bid_price": Decimal("0")},
        {"ask_price": Decimal("0")},
        {"bid_size": Decimal("-1")},
        {"ask_size": Decimal("-1")},
        {"ask_price": Decimal("99.99")},
        {"currency": "US"},
    ],
)
def test_invalid_quotes_fail_validation(overrides: dict[str, object]) -> None:
    values: dict[str, object] = {
        "event_time": EVENT_TIME,
        "symbol": "AAPL",
        "bid_price": Decimal("100"),
        "ask_price": Decimal("101"),
        "bid_size": Decimal("10"),
        "ask_size": Decimal("12"),
        "bid_exchange": "XNAS",
        "ask_exchange": "XNYS",
        "currency": "USD",
    }
    values.update(overrides)

    with pytest.raises(ValidationError):
        QuoteEvent.model_validate(values)


def make_bar(**overrides: object) -> BarEvent:
    values: dict[str, object] = {
        "event_time": datetime(2026, 1, 2, 15, 31, tzinfo=timezone.utc),
        "symbol": "AAPL",
        "interval": "1m",
        "window_start": EVENT_TIME,
        "window_end": datetime(2026, 1, 2, 15, 31, tzinfo=timezone.utc),
        "open": Decimal("100"),
        "high": Decimal("105"),
        "low": Decimal("99"),
        "close": Decimal("103"),
        "volume": Decimal("1000.25"),
    }
    values.update(overrides)
    return BarEvent.model_validate(values)


@pytest.mark.parametrize(
    "overrides",
    [
        {"open": Decimal("0")},
        {"volume": Decimal("-1")},
        {"high": Decimal("102")},
        {"low": Decimal("101")},
        {"high": Decimal("98")},
        {"window_end": EVENT_TIME},
        {"interval": ""},
    ],
)
def test_invalid_bars_fail_validation(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        make_bar(**overrides)


def test_naive_event_timestamp_is_rejected() -> None:
    with pytest.raises(ValidationError, match="timezone info"):
        make_trade(event_time=datetime(2026, 1, 2, 15, 30))

    with pytest.raises(ValidationError, match="timezone info"):
        make_bar(window_start=datetime(2026, 1, 2, 15, 30))


def test_serialization_round_trip_preserves_decimal_precision() -> None:
    event = make_trade()
    payload = serialize_event(event)
    data = json.loads(payload)

    assert data["price"] == "123.4500"
    assert data["quantity"] == "2.50"
    assert deserialize_event(payload) == event


def test_alpaca_trade_metadata_and_conditions_round_trip() -> None:
    event = make_trade(
        source="alpaca",
        provider_feed="iex",
        received_at=datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc),
        trade_id="123456",
        conditions=["@", "I"],
        tape="C",
        currency=None,
    )

    data = json.loads(serialize_event(event))

    assert data["schema_version"] == 2
    assert data["source"] == "alpaca"
    assert data["provider_feed"] == "iex"
    assert data["price"] == "123.4500"
    assert data["conditions"] == ["@", "I"]
    assert deserialize_event(serialize_event(event)) == event


@pytest.mark.parametrize(
    "event",
    [
        make_trade(),
        QuoteEvent(
            event_time=EVENT_TIME,
            symbol="AAPL",
            bid_price=Decimal("100"),
            ask_price=Decimal("101"),
            bid_size=Decimal("10"),
            ask_size=Decimal("12"),
            bid_exchange="XNAS",
            ask_exchange="XNYS",
            currency="USD",
        ),
        make_bar(),
    ],
)
def test_all_event_models_round_trip(event: MarketEvent) -> None:
    assert deserialize_event(serialize_event(event)) == event


def test_helpers_and_deserializer_reject_invalid_payloads() -> None:
    with pytest.raises(ValueError, match="Invalid event JSON"):
        deserialize_event(b"{")
    with pytest.raises(ValueError, match="Invalid event JSON"):
        deserialize_event(b"\xff")
    with pytest.raises(ValueError, match="must be an object"):
        deserialize_event(b"[]")
    with pytest.raises(ValueError, match="Unsupported event type"):
        get_event_type(b'{"event_type":"other"}')
    with pytest.raises(ValueError, match="Unsupported schema version"):
        validate_schema_version(b'{"schema_version":1}')
    with pytest.raises(ValueError, match="Unsupported schema version"):
        deserialize_event(b'{"event_type":"trade","schema_version":1}')


def test_documented_json_examples_validate() -> None:
    documentation = (
        Path(__file__).parents[3] / "docs" / "kafka" / "event-contracts.md"
    ).read_text()
    examples = [
        block
        for block in documentation.split("```json\n")[1:]
        for block in [block.split("\n```", 1)[0].encode("utf-8")]
    ]

    assert len(examples) == 3
    assert all(
        isinstance(deserialize_event(example), (TradeEvent, QuoteEvent, BarEvent))
        for example in examples
    )
