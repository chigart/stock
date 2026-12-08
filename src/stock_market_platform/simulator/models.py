"""Domain models and configuration for historical trading simulations."""

from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator


class OrderSide(StrEnum):
    BUY = "buy"
    SELL = "sell"


class OrderType(StrEnum):
    MARKET = "market"
    LIMIT = "limit"


class OrderStatus(StrEnum):
    PENDING = "pending"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class SimulationStatus(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    PAUSED = "paused"
    FINISHED = "finished"


class Instrument(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_key: str = Field(min_length=1)
    source_dataset: str = Field(min_length=1)
    category: str = Field(min_length=1)
    symbol: str = Field(min_length=1)


class DailyBar(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    trade_date: date
    instrument_key: str = Field(min_length=1)
    open: Decimal = Field(gt=0, allow_inf_nan=False)
    high: Decimal = Field(gt=0, allow_inf_nan=False)
    low: Decimal = Field(gt=0, allow_inf_nan=False)
    close: Decimal = Field(gt=0, allow_inf_nan=False)
    volume: Decimal = Field(ge=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_ohlc(self) -> Self:
        if self.high < max(self.open, self.low, self.close):
            raise ValueError("high must be greater than or equal to OHLC values")
        if self.low > min(self.open, self.high, self.close):
            raise ValueError("low must be less than or equal to OHLC values")
        if self.volume != self.volume.to_integral_value():
            raise ValueError("volume must be a whole number")
        return self


class SimulationConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    start_date: date
    end_date: date
    instrument_keys: tuple[str, ...] = Field(min_length=1)
    starting_cash: Decimal = Field(gt=0, allow_inf_nan=False)
    transaction_fee: Decimal = Field(default=Decimal("0"), ge=0, allow_inf_nan=False)
    slippage_bps: Decimal = Field(
        default=Decimal("0"), ge=0, lt=10_000, allow_inf_nan=False
    )
    maximum_order_quantity: int | None = Field(default=None, gt=0)
    benchmark_instrument_key: str | None = None

    @model_validator(mode="after")
    def validate_configuration(self) -> Self:
        if self.start_date > self.end_date:
            raise ValueError("start_date must be on or before end_date")
        if any(not key for key in self.instrument_keys):
            raise ValueError("instrument_keys must be non-empty")
        if len(set(self.instrument_keys)) != len(self.instrument_keys):
            raise ValueError("instrument_keys must be unique")
        if self.benchmark_instrument_key == "":
            raise ValueError("benchmark_instrument_key must be non-empty when provided")
        return self


class Order(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    order_id: str = Field(min_length=1)
    instrument_key: str
    side: OrderSide
    order_type: OrderType
    quantity: int
    limit_price: Decimal | None = Field(default=None, allow_inf_nan=False)
    status: OrderStatus = OrderStatus.PENDING
    submitted_at: date | None = None
    eligible_on: date | None = None
    filled_quantity: int = 0
    fill_price: Decimal | None = None
    fees_paid: Decimal = Decimal("0")
    reason: str | None = None

    @model_validator(mode="after")
    def validate_limit_order(self) -> Self:
        if self.status != OrderStatus.PENDING:
            return self
        if self.order_type == OrderType.LIMIT and self.limit_price is None:
            raise ValueError("limit orders require a limit_price")
        if self.order_type == OrderType.MARKET and self.limit_price is not None:
            raise ValueError("market orders must not specify a limit_price")
        return self


class Execution(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    execution_id: str = Field(min_length=1)
    order_id: str = Field(min_length=1)
    instrument_key: str = Field(min_length=1)
    executed_at: date
    side: OrderSide
    quantity: int = Field(gt=0)
    price: Decimal = Field(gt=0, allow_inf_nan=False)
    fee: Decimal = Field(ge=0, allow_inf_nan=False)
    slippage: Decimal = Field(ge=0, allow_inf_nan=False)


class Position(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_key: str
    quantity: int = Field(gt=0)
    average_cost: Decimal = Field(gt=0, allow_inf_nan=False)


class PortfolioSnapshot(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    trade_date: date
    cash: Decimal
    market_value: Decimal
    equity: Decimal
    realized_pnl: Decimal
    unrealized_pnl: Decimal
    daily_return: Decimal
    missing_instruments: tuple[str, ...] = ()
    positions: tuple[Position, ...] = ()


class SimulationMetrics(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    starting_equity: Decimal
    ending_equity: Decimal
    total_return: Decimal
    maximum_drawdown: Decimal
    benchmark_return: Decimal | None = None
    excess_return: Decimal | None = None
    completed_sessions: int = Field(ge=0)


class InstrumentCoverage(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument: Instrument
    first_date: date
    last_date: date


class DatasetInspection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_path: str
    rows: int = Field(ge=0)
    first_session: date
    last_session: date
    session_count: int = Field(ge=1)
    instruments: tuple[InstrumentCoverage, ...]


class SessionResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    snapshot: PortfolioSnapshot
    executions: tuple[Execution, ...] = ()
