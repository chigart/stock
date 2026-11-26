"""Deterministic synthetic market event generation."""

import random
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from uuid import NAMESPACE_URL, UUID, uuid5

from stock_market_platform.events import BarEvent, MarketEvent, QuoteEvent, TradeEvent

_RANDOM_SCALE = 1_000_000


@dataclass(frozen=True)
class SyntheticInstrument:
    """Price and quantity parameters for one synthetic instrument."""

    symbol: str
    starting_price: Decimal
    price_bounds: tuple[Decimal, Decimal]
    quantity_bounds: tuple[Decimal, Decimal]

    def __post_init__(self) -> None:
        if not self.symbol.strip():
            raise ValueError("symbol cannot be empty")
        price_minimum, price_maximum = self.price_bounds
        if price_minimum <= 0 or price_maximum < price_minimum:
            raise ValueError("price_bounds must be positive and ordered")
        if not price_minimum <= self.starting_price <= price_maximum:
            raise ValueError("starting_price must be within price_bounds")
        quantity_minimum, quantity_maximum = self.quantity_bounds
        if quantity_minimum <= 0 or quantity_maximum < quantity_minimum:
            raise ValueError("quantity_bounds must be positive and ordered")


DEFAULT_INSTRUMENTS = (
    SyntheticInstrument(
        "AAPL",
        Decimal("200"),
        (Decimal("150"), Decimal("300")),
        (Decimal("1"), Decimal("100")),
    ),
    SyntheticInstrument(
        "MSFT",
        Decimal("400"),
        (Decimal("300"), Decimal("500")),
        (Decimal("1"), Decimal("100")),
    ),
    SyntheticInstrument(
        "NVDA",
        Decimal("140"),
        (Decimal("100"), Decimal("200")),
        (Decimal("1"), Decimal("100")),
    ),
)


class SyntheticMarketDataGenerator:
    """Generate structurally valid, artificial trade, quote, and bar events."""

    def __init__(
        self,
        seed: int = 0,
        instruments: Sequence[SyntheticInstrument] = DEFAULT_INSTRUMENTS,
    ) -> None:
        if not instruments:
            raise ValueError("at least one instrument is required")
        symbols = [instrument.symbol for instrument in instruments]
        if len(set(symbols)) != len(symbols):
            raise ValueError("instrument symbols must be unique")

        self._instruments = {
            instrument.symbol: instrument for instrument in instruments
        }
        self._prices = {
            instrument.symbol: instrument.starting_price for instrument in instruments
        }
        self._rng = random.Random(seed)
        self._id_namespace = uuid5(NAMESPACE_URL, f"stock-market-platform:{seed}")
        self._sequence = 0

    @property
    def symbols(self) -> tuple[str, ...]:
        """Return configured symbols in their original order."""
        return tuple(self._instruments)

    def generate_trade(self, symbol: str, event_time: datetime) -> TradeEvent:
        instrument = self._get_instrument(symbol)
        price = self._next_price(instrument)
        event_id = self._next_event_id()
        return TradeEvent(
            event_id=event_id,
            event_time=event_time,
            symbol=symbol,
            trade_id=f"synthetic-{event_id}",
            price=price,
            quantity=self._random_decimal(*instrument.quantity_bounds),
            exchange="XNAS",
            currency="USD",
        )

    def generate_quote(self, symbol: str, event_time: datetime) -> QuoteEvent:
        instrument = self._get_instrument(symbol)
        mid_price = self._next_price(instrument)
        price_minimum, price_maximum = instrument.price_bounds
        maximum_spread = min(mid_price - price_minimum, price_maximum - mid_price)
        spread = self._random_decimal(Decimal(0), maximum_spread)
        return QuoteEvent(
            event_id=self._next_event_id(),
            event_time=event_time,
            symbol=symbol,
            bid_price=mid_price - spread,
            ask_price=mid_price + spread,
            bid_size=self._random_decimal(*instrument.quantity_bounds),
            ask_size=self._random_decimal(*instrument.quantity_bounds),
            bid_exchange="XNAS",
            ask_exchange="XNAS",
            currency="USD",
        )

    def generate_bar(
        self,
        symbol: str,
        window_start: datetime,
        window_end: datetime,
        interval: str = "1m",
    ) -> BarEvent:
        instrument = self._get_instrument(symbol)
        opening = self._next_price(instrument)
        closing = self._next_price(instrument)
        price_minimum, price_maximum = instrument.price_bounds
        high = self._random_decimal(max(opening, closing), price_maximum)
        low = self._random_decimal(price_minimum, min(opening, closing))
        return BarEvent(
            event_id=self._next_event_id(),
            event_time=window_end,
            symbol=symbol,
            interval=interval,
            window_start=window_start,
            window_end=window_end,
            open=opening,
            high=high,
            low=low,
            close=closing,
            volume=self._random_decimal(*instrument.quantity_bounds),
        )

    def generate_events(
        self,
        start_time: datetime,
        count: int,
        interval: timedelta = timedelta(minutes=1),
    ) -> Iterator[MarketEvent]:
        """Yield mixed event types at successive, deterministic event times."""
        if count < 0:
            raise ValueError("count cannot be negative")
        if interval <= timedelta(0):
            raise ValueError("interval must be positive")

        event_types = ("trade", "quote", "bar")
        for index in range(count):
            event_time = start_time + interval * (index + 1)
            symbol = self.symbols[(index // len(event_types)) % len(self.symbols)]
            event_type = event_types[index % len(event_types)]
            if event_type == "trade":
                yield self.generate_trade(symbol, event_time)
            elif event_type == "quote":
                yield self.generate_quote(symbol, event_time)
            else:
                yield self.generate_bar(symbol, event_time - interval, event_time)

    def _get_instrument(self, symbol: str) -> SyntheticInstrument:
        try:
            return self._instruments[symbol]
        except KeyError as error:
            raise ValueError(f"unconfigured synthetic symbol: {symbol}") from error

    def _next_price(self, instrument: SyntheticInstrument) -> Decimal:
        previous_price = self._prices[instrument.symbol]
        random_target = self._random_decimal(*instrument.price_bounds)
        price = (previous_price + random_target) / Decimal(2)
        self._prices[instrument.symbol] = price
        return price

    def _next_event_id(self) -> UUID:
        self._sequence += 1
        return uuid5(self._id_namespace, f"event:{self._sequence}")

    def _random_decimal(self, minimum: Decimal, maximum: Decimal) -> Decimal:
        if minimum == maximum:
            return minimum
        numerator = self._rng.randrange(_RANDOM_SCALE + 1)
        fraction = Decimal(numerator) / Decimal(_RANDOM_SCALE)
        return minimum + (maximum - minimum) * fraction
