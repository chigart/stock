"""Order, execution, and session performance routes."""

import hashlib
import json
from datetime import date
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Request, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from stock_market_platform.api.common import (
    api_error,
    owned_session,
    paged_rows,
    rebuild_engine,
)
from stock_market_platform.api.database import get_db
from stock_market_platform.api.models import (
    ExecutionRecord,
    OrderRecord,
    SnapshotRecord,
    User,
)
from stock_market_platform.api.schemas import (
    ExecutionResponse,
    OrderCreate,
    OrderResponse,
    PageResponse,
    SnapshotResponse,
)
from stock_market_platform.api.security import get_current_user
from stock_market_platform.api.service import (
    append_event,
    persist_engine_state,
)
from stock_market_platform.simulator.engine import SimulationStateError
from stock_market_platform.simulator.models import OrderSide, OrderStatus, Position

router = APIRouter(prefix="/api/v1/sessions/{session_id}", tags=["orders"])


@router.post(
    "/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
)
def submit_order(
    session_id: UUID,
    body: OrderCreate,
    request: Request,
    idempotency_key: str = Header(
        alias="Idempotency-Key", min_length=1, max_length=128
    ),
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> OrderRecord:
    simulation = owned_session(db, session_id, user.id, lock=True)
    body_json = body.model_dump(mode="json")
    request_hash = hashlib.sha256(
        json.dumps(body_json, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    existing = db.scalar(
        select(OrderRecord).where(
            OrderRecord.session_id == simulation.id,
            OrderRecord.idempotency_key == idempotency_key,
        )
    )
    if existing is not None:
        if existing.request_hash != request_hash:
            raise api_error(
                "idempotency_conflict",
                "Idempotency key was already used for a different order",
                status.HTTP_409_CONFLICT,
            )
        return existing
    engine = rebuild_engine(db, simulation, request.app.state.settings)
    try:
        order = engine.submit_order(
            instrument_key=body.instrument_key,
            side=body.side,
            order_type=body.order_type,
            quantity=body.quantity,
            limit_price=body.limit_price,
        )
    except SimulationStateError as error:
        raise api_error("invalid_state", str(error), status.HTTP_409_CONFLICT) from error
    except ValueError as error:
        raise api_error("invalid_order", str(error), 422) from error
    append_event(
        db,
        simulation,
        "submit_order",
        {
            "instrument_key": body.instrument_key,
            "side": body.side.value,
            "order_type": body.order_type.value,
            "quantity": body.quantity,
            "limit_price": (
                str(body.limit_price) if body.limit_price is not None else None
            ),
        },
    )
    persist_engine_state(
        db,
        simulation,
        engine,
        idempotency=(idempotency_key, request_hash),
    )
    db.flush()
    record = db.scalar(
        select(OrderRecord).where(
            OrderRecord.session_id == simulation.id,
            OrderRecord.engine_order_id == order.order_id,
        )
    )
    if record is None:
        raise RuntimeError("Persisted order could not be reloaded")
    db.commit()
    return record


@router.get("/orders", response_model=PageResponse[OrderResponse])
def list_orders(
    session_id: UUID,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    order_status: OrderStatus | None = Query(default=None, alias="status"),
    side: OrderSide | None = None,
    instrument_key: str | None = Query(default=None, min_length=1, max_length=256),
    sort_by: Literal["order_id", "submitted_at", "status"] = "order_id",
    sort_order: Literal["asc", "desc"] = "asc",
) -> PageResponse[OrderResponse]:
    simulation = owned_session(db, session_id, user.id)
    predicate = OrderRecord.session_id == simulation.id
    if order_status is not None:
        predicate = predicate & (OrderRecord.status == order_status.value)
    if side is not None:
        predicate = predicate & (OrderRecord.side == side.value)
    if instrument_key is not None:
        predicate = predicate & (OrderRecord.instrument_key == instrument_key)
    sort_columns = {
        "order_id": OrderRecord.engine_order_id,
        "submitted_at": OrderRecord.submitted_at,
        "status": OrderRecord.status,
    }
    sort_column = sort_columns[sort_by]
    items, total = paged_rows(
        db,
        OrderRecord,
        predicate,
        limit,
        offset,
        order_by=(
            sort_column.desc()
            if sort_order == "desc"
            else sort_column.asc()
        ),
    )
    return PageResponse[OrderResponse](
        items=[OrderResponse.model_validate(row) for row in items],
        limit=limit,
        offset=offset,
        total=total,
    )


@router.get("/orders/{order_id}", response_model=OrderResponse)
def get_order(
    session_id: UUID,
    order_id: str,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> OrderRecord:
    simulation = owned_session(db, session_id, user.id)
    order = db.scalar(
        select(OrderRecord).where(
            OrderRecord.session_id == simulation.id,
            OrderRecord.engine_order_id == order_id,
        )
    )
    if order is None:
        raise api_error("not_found", "Order not found", status.HTTP_404_NOT_FOUND)
    return order


@router.post("/orders/{order_id}/cancel", response_model=OrderResponse)
def cancel_order(
    session_id: UUID,
    order_id: str,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> OrderRecord:
    simulation = owned_session(db, session_id, user.id, lock=True)
    engine = rebuild_engine(db, simulation, request.app.state.settings)
    try:
        engine.cancel_order(order_id)
    except SimulationStateError as error:
        raise api_error("invalid_state", str(error), 409) from error
    except ValueError as error:
        raise api_error("invalid_order", str(error), 422) from error
    append_event(db, simulation, "cancel_order", {"order_id": order_id})
    persist_engine_state(db, simulation, engine)
    db.flush()
    order = db.scalar(
        select(OrderRecord).where(
            OrderRecord.session_id == simulation.id,
            OrderRecord.engine_order_id == order_id,
        )
    )
    if order is None:
        raise RuntimeError("Persisted order could not be reloaded")
    db.commit()
    return order


@router.get("/executions", response_model=PageResponse[ExecutionResponse])
def list_executions(
    session_id: UUID,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    instrument_key: str | None = Query(default=None, min_length=1, max_length=256),
    start_date: date | None = None,
    end_date: date | None = None,
    sort_order: Literal["asc", "desc"] = "asc",
) -> PageResponse[ExecutionResponse]:
    simulation = owned_session(db, session_id, user.id)
    if start_date is not None and end_date is not None and start_date > end_date:
        raise api_error(
            "invalid_range", "start_date must be on or before end_date", 422
        )
    predicate = ExecutionRecord.session_id == simulation.id
    if instrument_key is not None:
        predicate = predicate & (ExecutionRecord.instrument_key == instrument_key)
    if start_date is not None:
        predicate = predicate & (ExecutionRecord.executed_at >= start_date)
    if end_date is not None:
        predicate = predicate & (ExecutionRecord.executed_at <= end_date)
    items, total = paged_rows(
        db,
        ExecutionRecord,
        predicate,
        limit,
        offset,
        order_by=(
            ExecutionRecord.engine_execution_id.desc()
            if sort_order == "desc"
            else ExecutionRecord.engine_execution_id.asc()
        ),
    )
    return PageResponse[ExecutionResponse](
        items=[
            ExecutionResponse.model_validate(row) for row in items
        ],
        limit=limit,
        offset=offset,
        total=total,
    )


@router.get(
    "/snapshots",
    response_model=PageResponse[SnapshotResponse],
    tags=["performance"],
)
def list_snapshots(
    session_id: UUID,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    start_date: date | None = None,
    end_date: date | None = None,
    sort_order: Literal["asc", "desc"] = "asc",
) -> PageResponse[SnapshotResponse]:
    simulation = owned_session(db, session_id, user.id)
    if start_date is not None and end_date is not None and start_date > end_date:
        raise api_error(
            "invalid_range", "start_date must be on or before end_date", 422
        )
    predicate = SnapshotRecord.session_id == simulation.id
    if start_date is not None:
        predicate = predicate & (SnapshotRecord.trade_date >= start_date)
    if end_date is not None:
        predicate = predicate & (SnapshotRecord.trade_date <= end_date)
    total = int(
        db.scalar(select(func.count()).select_from(SnapshotRecord).where(predicate))
        or 0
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
    items = [
        SnapshotResponse(
            trade_date=row.trade_date,
            cash=row.cash,
            market_value=row.market_value,
            equity=row.equity,
            realized_pnl=row.realized_pnl,
            unrealized_pnl=row.unrealized_pnl,
            daily_return=row.daily_return,
            missing_instruments=row.missing_instruments,
            positions=[Position.model_validate(position) for position in row.positions],
        )
        for row in rows
    ]
    return PageResponse[SnapshotResponse](
        items=items,
        limit=limit,
        offset=offset,
        total=total,
    )
