from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from stock_market_platform.events import BarEvent, QuoteEvent, TradeEvent
from stock_market_platform.synthetic import (
    DEFAULT_INSTRUMENTS,
    SyntheticInstrument,
    SyntheticMarketDataGenerator,
)

EVENT_TIME = datetime(2026, 1, 2, 15, 30, tzinfo=timezone.utc)


def make_generator(seed: int = 17) -> SyntheticMarketDataGenerator:
    return SyntheticMarketDataGenerator(seed=seed)


def test_seed_reproduces_values_and_event_ids() -> None:
    first = list(make_generator().generate_events(EVENT_TIME, 9))
    second = list(make_generator().generate_events(EVENT_TIME, 9))

    assert first == second


def test_different_seeds_produce_different_values_and_ids() -> None:
    first = make_generator(17).generate_trade("AAPL", EVENT_TIME)
    second = make_generator(18).generate_trade("AAPL", EVENT_TIME)

    assert first.event_id != second.event_id
    assert first.price != second.price


def test_event_ids_are_unique_across_event_types() -> None:
    events = list(make_generator().generate_events(EVENT_TIME, 9))

    assert len({event.event_id for event in events}) == len(events)


def test_trade_generation_passes_model_validation_and_bounds() -> None:
    event = make_generator().generate_trade("AAPL", EVENT_TIME)
    instrument = DEFAULT_INSTRUMENTS[0]

    assert isinstance(event, TradeEvent)
    assert instrument.price_bounds[0] <= event.price <= instrument.price_bounds[1]
    assert (
        instrument.quantity_bounds[0] <= event.quantity <= instrument.quantity_bounds[1]
    )
    assert event.source == "synthetic"


def test_quote_generation_is_ordered_and_within_bounds() -> None:
    event = make_generator().generate_quote("AAPL", EVENT_TIME)
    instrument = DEFAULT_INSTRUMENTS[0]

    assert isinstance(event, QuoteEvent)
    assert instrument.price_bounds[0] <= event.bid_price <= event.ask_price
    assert event.ask_price <= instrument.price_bounds[1]
    assert event.bid_size >= 0
    assert event.ask_size >= 0
    assert event.source == "synthetic"


def test_bar_generation_has_valid_ohlc_and_window_timestamps() -> None:
    window_start = EVENT_TIME
    window_end = window_start + timedelta(minutes=1)
    event = make_generator().generate_bar("AAPL", window_start, window_end)
    instrument = DEFAULT_INSTRUMENTS[0]

    assert isinstance(event, BarEvent)
    assert event.window_start == window_start
    assert event.window_end == window_end
    assert event.event_time == window_end
    assert event.high >= max(event.open, event.close)
    assert event.low <= min(event.open, event.close)
    assert instrument.price_bounds[0] <= event.low <= event.high
    assert event.high <= instrument.price_bounds[1]
    assert event.volume >= 0
    assert event.source == "synthetic"


def test_configured_symbols_and_price_parameters_are_used() -> None:
    instrument = SyntheticInstrument(
        symbol="TEST",
        starting_price=Decimal("10"),
        price_bounds=(Decimal("9"), Decimal("11")),
        quantity_bounds=(Decimal("2"), Decimal("3")),
    )
    generator = SyntheticMarketDataGenerator(seed=1, instruments=(instrument,))

    event = generator.generate_trade("TEST", EVENT_TIME)

    assert generator.symbols == ("TEST",)
    assert event.symbol == "TEST"
    assert Decimal("9") <= event.price <= Decimal("11")
    assert Decimal("2") <= event.quantity <= Decimal("3")


def test_event_iterator_advances_timestamps_and_cycles_types_and_symbols() -> None:
    generator = SyntheticMarketDataGenerator(seed=1)
    events = list(generator.generate_events(EVENT_TIME, 6, timedelta(seconds=5)))

    assert [event.event_time for event in events] == [
        EVENT_TIME + timedelta(seconds=5 * offset) for offset in range(1, 7)
    ]
    assert [event.event_type for event in events] == [
        "trade",
        "quote",
        "bar",
        "trade",
        "quote",
        "bar",
    ]
    assert [event.symbol for event in events] == [
        "AAPL",
        "AAPL",
        "AAPL",
        "MSFT",
        "MSFT",
        "MSFT",
    ]


@pytest.mark.parametrize(
    ("starting_price", "price_bounds", "quantity_bounds"),
    [
        (Decimal("0"), (Decimal("1"), Decimal("2")), (Decimal("1"), Decimal("2"))),
        (Decimal("3"), (Decimal("1"), Decimal("2")), (Decimal("1"), Decimal("2"))),
        (Decimal("1"), (Decimal("1"), Decimal("2")), (Decimal("0"), Decimal("2"))),
    ],
)
def test_invalid_instrument_parameters_are_rejected(
    starting_price: Decimal,
    price_bounds: tuple[Decimal, Decimal],
    quantity_bounds: tuple[Decimal, Decimal],
) -> None:
    with pytest.raises(ValueError):
        SyntheticInstrument(
            "TEST",
            starting_price,
            price_bounds,
            quantity_bounds,
        )


def test_unknown_symbols_and_invalid_event_counts_are_rejected() -> None:
    generator = make_generator()

    with pytest.raises(ValueError, match="unconfigured synthetic symbol"):
        generator.generate_trade("UNKNOWN", EVENT_TIME)
    with pytest.raises(ValueError, match="count"):
        list(generator.generate_events(EVENT_TIME, -1))
    with pytest.raises(ValueError, match="interval"):
        list(generator.generate_events(EVENT_TIME, 1, timedelta(0)))
