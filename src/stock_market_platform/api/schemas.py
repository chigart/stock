"""Validated API request and response schemas."""

import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Generic, Literal, TypeVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from stock_market_platform.simulator.models import (
    DailyBar,
    DatasetInspection,
    Instrument,
    OrderSide,
    OrderType,
    PortfolioSnapshot,
    Position,
    SimulationConfig,
    SimulationMetrics,
)

_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
ItemT = TypeVar("ItemT")


class ApiModel(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)


class RegisterRequest(ApiModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=12, max_length=256)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: str) -> str:
        normalized = value.strip().casefold()
        if not _EMAIL.fullmatch(normalized):
            raise ValueError("email must be a valid address")
        return normalized


class LoginRequest(ApiModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=256)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: str) -> str:
        return value.strip().casefold()


class UserResponse(ApiModel):
    id: UUID
    email: str
    created_at: datetime


class TokenResponse(ApiModel):
    access_token: str
    token_type: str = "bearer"
    expires_at: datetime


class PortfolioCreate(ApiModel):
    name: str = Field(min_length=1, max_length=120)
    starting_cash: Decimal = Field(gt=0, max_digits=76, decimal_places=38)


class PortfolioUpdate(ApiModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    starting_cash: Decimal | None = Field(
        default=None, gt=0, max_digits=76, decimal_places=38
    )

    @field_validator("name")
    @classmethod
    def strip_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        name = value.strip()
        if not name:
            raise ValueError("portfolio name must not be empty")
        return name


class PortfolioResponse(ApiModel):
    id: UUID
    name: str
    starting_cash: Decimal
    cash: Decimal | None
    market_value: Decimal | None
    equity: Decimal | None
    realized_pnl: Decimal | None
    unrealized_pnl: Decimal | None
    holdings: list[Position]
    instruments: list[Instrument] = Field(default_factory=list)
    simulation_available: bool = True
    created_at: datetime


class SessionCreate(ApiModel):
    portfolio_id: UUID
    dataset_path: str | None = Field(default=None, min_length=1, max_length=1024)
    start_date: date
    end_date: date
    instrument_keys: tuple[str, ...] = Field(min_length=1)
    transaction_fee: Decimal = Field(
        default=Decimal("0"), ge=0, max_digits=76, decimal_places=38
    )
    slippage_bps: Decimal = Field(
        default=Decimal("0"),
        ge=0,
        lt=10_000,
        max_digits=12,
        decimal_places=6,
    )
    maximum_order_quantity: int | None = Field(
        default=None, gt=0, le=1_000_000_000
    )
    benchmark_instrument_key: str | None = Field(default=None, min_length=1)


class SessionConfigure(ApiModel):
    start_date: date
    end_date: date
    instrument_keys: tuple[str, ...] = Field(min_length=1)
    transaction_fee: Decimal = Field(
        default=Decimal("0"), ge=0, max_digits=76, decimal_places=38
    )
    slippage_bps: Decimal = Field(
        default=Decimal("0"),
        ge=0,
        lt=10_000,
        max_digits=12,
        decimal_places=6,
    )
    maximum_order_quantity: int | None = Field(
        default=None, gt=0, le=1_000_000_000
    )
    benchmark_instrument_key: str | None = Field(default=None, min_length=1)


class OrderCreate(ApiModel):
    instrument_key: str = Field(min_length=1, max_length=256)
    side: OrderSide
    order_type: OrderType
    quantity: int = Field(gt=0, le=1_000_000_000)
    limit_price: Decimal | None = Field(
        default=None, gt=0, max_digits=76, decimal_places=38
    )


class DatasetInspectionResponse(ApiModel):
    inspection: DatasetInspection
    dataset_version: str


class QuickStartRequest(ApiModel):
    preset_id: Literal["dotcom", "financial_crisis", "covid_crash"]
    portfolio_id: UUID | None = None


class QuickStartPresetResponse(ApiModel):
    id: str
    title: str
    description: str
    start_date: date
    end_date: date
    instrument_count: int = Field(ge=1)


class QuickStartOptionsResponse(ApiModel):
    dataset_version: str
    default_preset_id: str
    presets: list[QuickStartPresetResponse]


class SessionResponse(ApiModel):
    id: UUID
    portfolio_id: UUID
    dataset_path: str
    dataset_version: str
    status: str
    current_date: date | None
    config: SimulationConfig
    instruments: list[Instrument]
    metrics: SimulationMetrics
    positions: list[Position]
    current_market_data: dict[str, DailyBar]
    daily_returns: dict[str, Decimal | None]
    latest_snapshot: PortfolioSnapshot | None
    version: int
    created_at: datetime
    updated_at: datetime


class SessionListResponse(ApiModel):
    id: UUID
    portfolio_id: UUID
    dataset_path: str
    dataset_version: str
    status: str
    current_date: date | None
    config: SimulationConfig | None
    instruments: list[Instrument] = Field(default_factory=list)
    simulation_available: bool
    version: int
    created_at: datetime
    updated_at: datetime


class LifecycleResponse(ApiModel):
    session: SessionResponse
    result: dict[str, Any] | None = None


class OrderResponse(ApiModel):
    id: UUID
    session_id: UUID
    engine_order_id: str
    instrument_key: str
    side: str
    order_type: str
    quantity: int
    status: str
    submitted_at: date | None
    payload: dict[str, Any]


class ExecutionResponse(ApiModel):
    id: UUID
    session_id: UUID
    engine_order_id: str
    engine_execution_id: str
    instrument_key: str
    executed_at: date
    side: str
    quantity: int
    price: Decimal
    fee: Decimal
    slippage: Decimal


class SnapshotResponse(ApiModel):
    trade_date: date
    cash: Decimal
    market_value: Decimal
    equity: Decimal
    realized_pnl: Decimal
    unrealized_pnl: Decimal
    daily_return: Decimal
    missing_instruments: list[str]
    positions: list[Position]


class PortfolioPerformanceResponse(ApiModel):
    simulation_id: UUID | None
    metrics: SimulationMetrics | None
    items: list[SnapshotResponse]
    limit: int
    offset: int
    total: int
    simulation_available: bool = True


class PageResponse(ApiModel, Generic[ItemT]):
    items: list[ItemT]
    limit: int
    offset: int
    total: int


class DailyMarketPerformanceResponse(ApiModel):
    trade_date: date
    source_dataset: str
    category: str
    instrument_count: int
    advancing_count: int
    declining_count: int
    unchanged_count: int
    average_intraday_return_pct: Decimal
    total_volume: Decimal
    dollar_volume: Decimal
    generated_at: datetime


class InstrumentPerformanceResponse(ApiModel):
    instrument_key: str
    source_dataset: str
    category: str
    symbol: str
    first_date: date
    last_date: date
    first_open: Decimal
    last_close: Decimal
    period_return_pct: Decimal
    trading_days: int
    total_volume: Decimal
    highest_price: Decimal
    lowest_price: Decimal
    generated_at: datetime


class DailyTradingVolumeResponse(ApiModel):
    instrument_key: str
    trade_date: date
    source_dataset: str
    category: str
    symbol: str
    volume: Decimal
    dollar_volume: Decimal
    generated_at: datetime
