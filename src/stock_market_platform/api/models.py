"""Transactional SQLAlchemy models for users and simulation state."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

MONEY = Numeric(76, 38, asdecimal=True)


def utc_now() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    email: Mapped[str] = mapped_column(String(320), unique=True, index=True)
    password_hash: Mapped[str] = mapped_column(String(256))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)


class ApiToken(Base):
    __tablename__ = "api_tokens"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("users.id", ondelete="CASCADE"), index=True
    )
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Portfolio(Base):
    __tablename__ = "portfolios"
    __table_args__ = (
        CheckConstraint("starting_cash > 0", name="ck_portfolio_starting_cash"),
        CheckConstraint("length(trim(name)) > 0", name="ck_portfolio_name"),
        Index("ix_portfolios_user_created", "user_id", "created_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("users.id", ondelete="CASCADE"), index=True
    )
    name: Mapped[str] = mapped_column(String(120))
    starting_cash: Mapped[Decimal] = mapped_column(MONEY)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )


class SimulationSession(Base):
    __tablename__ = "simulation_sessions"
    __table_args__ = (
        CheckConstraint(
            "status IN ('created', 'running', 'paused', 'finished')",
            name="ck_simulation_status",
        ),
        CheckConstraint("version >= 0", name="ck_simulation_version"),
        CheckConstraint("length(dataset_path) > 0", name="ck_simulation_dataset_path"),
        Index("ix_simulations_portfolio_updated", "portfolio_id", "updated_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    portfolio_id: Mapped[UUID] = mapped_column(
        ForeignKey("portfolios.id", ondelete="CASCADE"), index=True
    )
    dataset_path: Mapped[str] = mapped_column(Text)
    dataset_version: Mapped[str] = mapped_column(String(64))
    config: Mapped[dict[str, Any]] = mapped_column(JSON)
    status: Mapped[str] = mapped_column(String(16), default="created", index=True)
    current_date: Mapped[Any | None] = mapped_column(Date)
    version: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now
    )


class SessionEvent(Base):
    __tablename__ = "session_events"
    __table_args__ = (
        UniqueConstraint("session_id", "sequence", name="uq_session_event_sequence"),
        CheckConstraint("sequence > 0", name="ck_session_event_sequence"),
        Index("ix_session_events_session_sequence", "session_id", "sequence"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("simulation_sessions.id", ondelete="CASCADE")
    )
    sequence: Mapped[int] = mapped_column(Integer)
    event_type: Mapped[str] = mapped_column(String(32))
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now
    )


class OrderRecord(Base):
    __tablename__ = "orders"
    __table_args__ = (
        UniqueConstraint("session_id", "engine_order_id", name="uq_order_engine_id"),
        UniqueConstraint(
            "session_id", "idempotency_key", name="uq_order_idempotency_key"
        ),
        CheckConstraint("quantity > 0", name="ck_order_quantity"),
        CheckConstraint("side IN ('buy', 'sell')", name="ck_order_side"),
        CheckConstraint(
            "order_type IN ('market', 'limit')", name="ck_order_type"
        ),
        CheckConstraint(
            "status IN ('pending', 'filled', 'cancelled', 'rejected')",
            name="ck_order_status",
        ),
        Index("ix_orders_session_status", "session_id", "status"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("simulation_sessions.id", ondelete="CASCADE")
    )
    engine_order_id: Mapped[str] = mapped_column(String(32))
    idempotency_key: Mapped[str | None] = mapped_column(String(128))
    request_hash: Mapped[str | None] = mapped_column(String(64))
    instrument_key: Mapped[str] = mapped_column(String(256))
    side: Mapped[str] = mapped_column(String(8))
    order_type: Mapped[str] = mapped_column(String(8))
    quantity: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(16), index=True)
    submitted_at: Mapped[Any | None] = mapped_column(Date)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)


class ExecutionRecord(Base):
    __tablename__ = "executions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["session_id", "engine_order_id"],
            ["orders.session_id", "orders.engine_order_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("session_id", "engine_execution_id", name="uq_execution_id"),
        CheckConstraint("quantity > 0", name="ck_execution_quantity"),
        CheckConstraint("price > 0", name="ck_execution_price"),
        CheckConstraint("fee >= 0", name="ck_execution_fee"),
        CheckConstraint("slippage >= 0", name="ck_execution_slippage"),
        CheckConstraint("side IN ('buy', 'sell')", name="ck_execution_side"),
        Index("ix_executions_session_date", "session_id", "executed_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("simulation_sessions.id", ondelete="CASCADE")
    )
    engine_order_id: Mapped[str] = mapped_column(String(32))
    engine_execution_id: Mapped[str] = mapped_column(String(32))
    instrument_key: Mapped[str] = mapped_column(String(256))
    executed_at: Mapped[Any] = mapped_column(Date)
    side: Mapped[str] = mapped_column(String(8))
    quantity: Mapped[int] = mapped_column(BigInteger)
    price: Mapped[Decimal] = mapped_column(MONEY)
    fee: Mapped[Decimal] = mapped_column(MONEY)
    slippage: Mapped[Decimal] = mapped_column(MONEY)


class PositionRecord(Base):
    __tablename__ = "positions"
    __table_args__ = (
        UniqueConstraint("session_id", "instrument_key", name="uq_position_instrument"),
        CheckConstraint("quantity > 0", name="ck_position_quantity"),
        CheckConstraint("average_cost > 0", name="ck_position_average_cost"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("simulation_sessions.id", ondelete="CASCADE")
    )
    instrument_key: Mapped[str] = mapped_column(String(256))
    quantity: Mapped[int] = mapped_column(BigInteger)
    average_cost: Mapped[Decimal] = mapped_column(MONEY)


class SnapshotRecord(Base):
    __tablename__ = "portfolio_snapshots"
    __table_args__ = (
        UniqueConstraint("session_id", "trade_date", name="uq_snapshot_session_date"),
        CheckConstraint("market_value >= 0", name="ck_snapshot_market_value"),
        Index("ix_snapshots_session_date", "session_id", "trade_date"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("simulation_sessions.id", ondelete="CASCADE")
    )
    trade_date: Mapped[Any] = mapped_column(Date)
    cash: Mapped[Decimal] = mapped_column(MONEY)
    market_value: Mapped[Decimal] = mapped_column(MONEY)
    equity: Mapped[Decimal] = mapped_column(MONEY)
    realized_pnl: Mapped[Decimal] = mapped_column(MONEY)
    unrealized_pnl: Mapped[Decimal] = mapped_column(MONEY)
    daily_return: Mapped[Decimal] = mapped_column(MONEY)
    missing_instruments: Mapped[list[str]] = mapped_column(JSON, default=list)
    positions: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
