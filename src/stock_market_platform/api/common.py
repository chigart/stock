"""Shared ownership checks, responses, and API error helpers."""

import logging
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from stock_market_platform.api.config import ApiSettings
from stock_market_platform.api.models import (
    Portfolio,
    PositionRecord,
    SimulationSession,
    SnapshotRecord,
)
from stock_market_platform.api.schemas import PortfolioResponse
from stock_market_platform.api.service import (
    create_engine as reconstruct_engine,
)
from stock_market_platform.api.service import (
    ownership_scoped_session,
)
from stock_market_platform.simulator.catalog import load_gold_game_catalog
from stock_market_platform.simulator.engine import HistoricalSimulation
from stock_market_platform.simulator.gold_manifest import gold_manifest_version
from stock_market_platform.simulator.models import Position

logger = logging.getLogger(__name__)


def api_error(code: str, message: str, status_code: int) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail={"code": code, "message": message},
    )


def is_simulation_unavailable_error(error: HTTPException) -> bool:
    return (
        error.status_code == status.HTTP_503_SERVICE_UNAVAILABLE
        and isinstance(error.detail, dict)
        and error.detail.get("code") == "simulation_unavailable"
    )


def owned_portfolio(
    db: Session,
    portfolio_id: UUID,
    user_id: UUID,
    *,
    lock: bool = False,
) -> Portfolio:
    statement = select(Portfolio).where(
        Portfolio.id == portfolio_id,
        Portfolio.user_id == user_id,
    )
    if lock:
        statement = statement.with_for_update()
    portfolio = db.scalar(statement)
    if portfolio is None:
        raise api_error("not_found", "Portfolio not found", status.HTTP_404_NOT_FOUND)
    return portfolio


def owned_session(
    db: Session,
    session_id: UUID,
    user_id: UUID,
    *,
    lock: bool = False,
) -> SimulationSession:
    simulation = ownership_scoped_session(db, session_id, user_id, lock=lock)
    if simulation is None:
        raise api_error(
            "not_found", "Simulation session not found", status.HTTP_404_NOT_FOUND
        )
    return simulation


def rebuild_engine(
    db: Session,
    simulation: SimulationSession,
    settings: ApiSettings,
) -> HistoricalSimulation:
    try:
        return reconstruct_engine(simulation, settings.data_lake_root, db)
    except (OSError, ValueError) as error:
        logger.exception("Could not reconstruct persisted simulation")
        raise api_error(
            "simulation_unavailable",
            "The historical dataset or persisted simulation state is unavailable",
            status.HTTP_503_SERVICE_UNAVAILABLE,
        ) from error


def portfolio_response(
    db: Session,
    portfolio: Portfolio,
    settings: ApiSettings,
) -> PortfolioResponse:
    simulation = db.scalar(
        select(SimulationSession)
        .where(SimulationSession.portfolio_id == portfolio.id)
        .order_by(SimulationSession.updated_at.desc())
        .limit(1)
    )
    if simulation is None:
        return PortfolioResponse(
            id=portfolio.id,
            name=portfolio.name,
            starting_cash=portfolio.starting_cash,
            cash=portfolio.starting_cash,
            market_value=Decimal("0"),
            equity=portfolio.starting_cash,
            realized_pnl=Decimal("0"),
            unrealized_pnl=Decimal("0"),
            holdings=[],
            instruments=[],
            created_at=portfolio.created_at,
        )
    try:
        engine = rebuild_engine(db, simulation, settings)
    except HTTPException as error:
        if not is_simulation_unavailable_error(error):
            raise
        return PortfolioResponse(
            id=portfolio.id,
            name=portfolio.name,
            starting_cash=portfolio.starting_cash,
            cash=None,
            market_value=None,
            equity=None,
            realized_pnl=None,
            unrealized_pnl=None,
            holdings=[],
            instruments=[],
            simulation_available=False,
            created_at=portfolio.created_at,
        )
    latest = engine.snapshots[-1] if engine.snapshots else None
    return PortfolioResponse(
        id=portfolio.id,
        name=portfolio.name,
        starting_cash=portfolio.starting_cash,
        cash=latest.cash if latest else engine.config.starting_cash,
        market_value=latest.market_value if latest else Decimal("0"),
        equity=latest.equity if latest else engine.config.starting_cash,
        realized_pnl=latest.realized_pnl if latest else Decimal("0"),
        unrealized_pnl=latest.unrealized_pnl if latest else Decimal("0"),
        holdings=list(engine.positions),
        instruments=[
            instrument
            for instrument in engine.instruments
            if any(
                position.instrument_key == instrument.instrument_key
                for position in engine.positions
            )
        ],
        created_at=portfolio.created_at,
    )


def lightweight_portfolio_response(
    db: Session,
    portfolio: Portfolio,
    settings: ApiSettings,
) -> PortfolioResponse:
    simulation = db.scalar(
        select(SimulationSession)
        .where(SimulationSession.portfolio_id == portfolio.id)
        .order_by(SimulationSession.updated_at.desc())
        .limit(1)
    )
    if simulation is None:
        return PortfolioResponse(
            id=portfolio.id,
            name=portfolio.name,
            starting_cash=portfolio.starting_cash,
            cash=portfolio.starting_cash,
            market_value=Decimal("0"),
            equity=portfolio.starting_cash,
            realized_pnl=Decimal("0"),
            unrealized_pnl=Decimal("0"),
            holdings=[],
            instruments=[],
            created_at=portfolio.created_at,
        )

    try:
        current_version = gold_manifest_version(settings.data_lake_root)
    except ValueError:
        current_version = None
    if current_version is None or simulation.dataset_version != current_version:
        return PortfolioResponse(
            id=portfolio.id,
            name=portfolio.name,
            starting_cash=portfolio.starting_cash,
            cash=None,
            market_value=None,
            equity=None,
            realized_pnl=None,
            unrealized_pnl=None,
            holdings=[],
            instruments=[],
            simulation_available=False,
            created_at=portfolio.created_at,
        )

    try:
        catalog, _ = load_gold_game_catalog(
            settings.data_lake_root,
            dataset_path=simulation.dataset_path,
        )
    except ValueError as error:
        raise api_error("invalid_dataset", str(error), 422) from error
    if catalog.inspection is None:
        raise api_error(
            "invalid_dataset",
            "The precompiled Gold game catalog has no instrument metadata",
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        )
    snapshot = db.scalar(
        select(SnapshotRecord)
        .where(SnapshotRecord.session_id == simulation.id)
        .order_by(SnapshotRecord.trade_date.desc())
        .limit(1)
    )
    positions = [
        Position(
            instrument_key=row.instrument_key,
            quantity=row.quantity,
            average_cost=row.average_cost,
        )
        for row in db.scalars(
            select(PositionRecord).where(PositionRecord.session_id == simulation.id)
        )
    ]
    metadata = {
        coverage.instrument.instrument_key: coverage.instrument
        for coverage in catalog.inspection.instruments
    }
    missing_metadata = sorted(
        position.instrument_key
        for position in positions
        if position.instrument_key not in metadata
    )
    if missing_metadata:
        raise api_error(
            "invalid_dataset",
            "Gold game catalog is missing instruments: "
            + ", ".join(missing_metadata),
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        )
    return PortfolioResponse(
        id=portfolio.id,
        name=portfolio.name,
        starting_cash=portfolio.starting_cash,
        cash=snapshot.cash if snapshot else portfolio.starting_cash,
        market_value=snapshot.market_value if snapshot else Decimal("0"),
        equity=snapshot.equity if snapshot else portfolio.starting_cash,
        realized_pnl=snapshot.realized_pnl if snapshot else Decimal("0"),
        unrealized_pnl=snapshot.unrealized_pnl if snapshot else Decimal("0"),
        holdings=positions,
        instruments=[metadata[position.instrument_key] for position in positions],
        created_at=portfolio.created_at,
    )


def paged_rows(
    db: Session,
    model: type[Any],
    predicate: Any,
    limit: int,
    offset: int,
    order_by: Any | None = None,
) -> tuple[list[Any], int]:
    from sqlalchemy import func

    total = int(db.scalar(select(func.count()).select_from(model).where(predicate)) or 0)
    rows = list(
        db.scalars(
            select(model)
            .where(predicate)
            .order_by(order_by if order_by is not None else model.id)
            .offset(offset)
            .limit(limit)
        )
    )
    return rows, total
