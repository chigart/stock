"""Portfolio and performance routes."""

from datetime import date
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from stock_market_platform.api.common import (
    api_error,
    is_simulation_unavailable_error,
    lightweight_portfolio_response,
    owned_portfolio,
    portfolio_response,
    rebuild_engine,
)
from stock_market_platform.api.database import get_db
from stock_market_platform.api.models import (
    Portfolio,
    SimulationSession,
    SnapshotRecord,
    User,
)
from stock_market_platform.api.schemas import (
    PortfolioCreate,
    PortfolioPerformanceResponse,
    PortfolioResponse,
    PortfolioUpdate,
    SnapshotResponse,
)
from stock_market_platform.api.security import get_current_user
from stock_market_platform.simulator.models import Position

router = APIRouter(prefix="/api/v1", tags=["portfolios"])


@router.post(
    "/portfolios",
    response_model=PortfolioResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_portfolio(
    body: PortfolioCreate,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> PortfolioResponse:
    name = body.name.strip()
    if not name:
        raise api_error("invalid_name", "Portfolio name must not be empty", 422)
    portfolio = Portfolio(
        user_id=user.id,
        name=name,
        starting_cash=body.starting_cash,
    )
    db.add(portfolio)
    db.commit()
    db.refresh(portfolio)
    return portfolio_response(db, portfolio, request.app.state.settings)


@router.get("/portfolios", response_model=list[PortfolioResponse])
def list_portfolios(
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> list[PortfolioResponse]:
    portfolios = db.scalars(
        select(Portfolio)
        .where(Portfolio.user_id == user.id)
        .order_by(Portfolio.created_at, Portfolio.id)
    )
    return [
        lightweight_portfolio_response(db, portfolio, request.app.state.settings)
        for portfolio in portfolios
    ]


@router.get("/portfolios/{portfolio_id}", response_model=PortfolioResponse)
def get_portfolio(
    portfolio_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> PortfolioResponse:
    portfolio = owned_portfolio(db, portfolio_id, user.id)
    return portfolio_response(db, portfolio, request.app.state.settings)


@router.patch("/portfolios/{portfolio_id}", response_model=PortfolioResponse)
def update_portfolio(
    portfolio_id: UUID,
    body: PortfolioUpdate,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> PortfolioResponse:
    portfolio = owned_portfolio(db, portfolio_id, user.id, lock=True)
    if body.name is None and body.starting_cash is None:
        raise api_error("empty_update", "At least one portfolio field is required", 422)
    if body.name is not None:
        portfolio.name = body.name
    if body.starting_cash is not None:
        has_sessions = db.scalar(
            select(SimulationSession.id)
            .where(SimulationSession.portfolio_id == portfolio.id)
            .limit(1)
        )
        if has_sessions is not None:
            raise api_error(
                "portfolio_in_use",
                "Starting cash cannot change after a simulation has been created",
                409,
            )
        portfolio.starting_cash = body.starting_cash
    db.commit()
    return portfolio_response(db, portfolio, request.app.state.settings)


@router.delete("/portfolios/{portfolio_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_portfolio(
    portfolio_id: UUID,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> Response:
    portfolio = owned_portfolio(db, portfolio_id, user.id, lock=True)
    has_sessions = db.scalar(
        select(SimulationSession.id)
        .where(SimulationSession.portfolio_id == portfolio.id)
        .limit(1)
    )
    if has_sessions is not None:
        raise api_error(
            "portfolio_in_use",
            "Portfolios with simulation history cannot be deleted",
            409,
        )
    db.delete(portfolio)
    db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    "/portfolios/{portfolio_id}/performance",
    response_model=PortfolioPerformanceResponse,
)
def portfolio_performance(
    portfolio_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    start_date: date | None = None,
    end_date: date | None = None,
    sort_order: Literal["asc", "desc"] = "asc",
) -> PortfolioPerformanceResponse:
    portfolio = owned_portfolio(db, portfolio_id, user.id)
    if start_date is not None and end_date is not None and start_date > end_date:
        raise api_error("invalid_range", "start_date must be on or before end_date", 422)
    simulation = db.scalar(
        select(SimulationSession)
        .where(SimulationSession.portfolio_id == portfolio.id)
        .order_by(SimulationSession.updated_at.desc())
        .limit(1)
    )
    if simulation is None:
        return PortfolioPerformanceResponse(
            simulation_id=None,
            metrics=None,
            items=[],
            limit=limit,
            offset=offset,
            total=0,
        )
    try:
        engine = rebuild_engine(db, simulation, request.app.state.settings)
    except HTTPException as error:
        if not is_simulation_unavailable_error(error):
            raise
        return PortfolioPerformanceResponse(
            simulation_id=simulation.id,
            metrics=None,
            items=[],
            limit=limit,
            offset=offset,
            total=0,
            simulation_available=False,
        )
    predicate = SnapshotRecord.session_id == simulation.id
    if start_date is not None:
        predicate = predicate & (SnapshotRecord.trade_date >= start_date)
    if end_date is not None:
        predicate = predicate & (SnapshotRecord.trade_date <= end_date)
    total = int(
        db.scalar(select(func.count()).select_from(SnapshotRecord).where(predicate)) or 0
    )
    rows = list(
        db.scalars(
            select(SnapshotRecord)
            .where(predicate)
            .order_by(
                SnapshotRecord.trade_date.desc()
                if sort_order == "desc"
                else SnapshotRecord.trade_date.asc()
            )
            .offset(offset)
            .limit(limit)
        )
    )
    return PortfolioPerformanceResponse(
        simulation_id=simulation.id,
        metrics=engine.metrics,
        items=[
            SnapshotResponse(
                trade_date=row.trade_date,
                cash=row.cash,
                market_value=row.market_value,
                equity=row.equity,
                realized_pnl=row.realized_pnl,
                unrealized_pnl=row.unrealized_pnl,
                daily_return=row.daily_return,
                missing_instruments=row.missing_instruments,
                positions=[
                    Position.model_validate(position) for position in row.positions
                ],
            )
            for row in rows
        ],
        limit=limit,
        offset=offset,
        total=total,
    )
