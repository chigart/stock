"""Historical engine reconstruction and transactional state persistence."""

import hashlib
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session

from stock_market_platform.api.models import (
    ExecutionRecord,
    OrderRecord,
    Portfolio,
    PositionRecord,
    SessionEvent,
    SimulationSession,
    SnapshotRecord,
    utc_now,
)
from stock_market_platform.simulator.dataset import (
    inspect_gold_dataset,
    load_gold_market_data,
    pre_session_history_start,
)
from stock_market_platform.simulator.engine import HistoricalSimulation
from stock_market_platform.simulator.models import (
    OrderSide,
    OrderType,
    SimulationConfig,
)


def inspect_dataset(
    gold_root: Path, dataset_path: str | None = None
) -> tuple[Any, str]:
    inspection = inspect_gold_dataset(gold_root, dataset_path=dataset_path)
    manifest_path = gold_root.expanduser().resolve() / "manifest.json"
    version = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    return inspection, version


def create_engine(
    session: SimulationSession, gold_root: Path, db: Session
) -> HistoricalSimulation:
    manifest_path = gold_root.expanduser().resolve() / "manifest.json"
    try:
        manifest_version = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    except OSError as error:
        raise ValueError(f"Cannot read pinned Gold manifest {manifest_path}") from error
    if manifest_version != session.dataset_version:
        raise ValueError("Gold manifest changed since this simulation was created")
    config = SimulationConfig.model_validate(session.config)
    market_data = load_gold_market_data(
        gold_root,
        dataset_path=session.dataset_path,
        instrument_keys=tuple(
            dict.fromkeys(
                (
                    *config.instrument_keys,
                    *((config.benchmark_instrument_key,)
                      if config.benchmark_instrument_key
                      else ()),
                )
            )
        ),
        start_date=config.start_date,
        end_date=config.end_date,
        history_start_date=pre_session_history_start(config.start_date),
    )
    engine = HistoricalSimulation(config, market_data)
    events = db.scalars(
        select(SessionEvent)
        .where(SessionEvent.session_id == session.id)
        .order_by(SessionEvent.sequence)
    )
    for event in events:
        payload = event.payload
        if event.event_type == "start":
            engine.start()
        elif event.event_type == "pause":
            engine.pause()
        elif event.event_type == "resume":
            engine.resume()
        elif event.event_type == "advance":
            engine.advance()
        elif event.event_type == "submit_order":
            engine.submit_order(
                instrument_key=str(payload["instrument_key"]),
                side=OrderSide(str(payload["side"])),
                order_type=OrderType(str(payload["order_type"])),
                quantity=int(payload["quantity"]),
                limit_price=(
                    Decimal(str(payload["limit_price"]))
                    if payload.get("limit_price") is not None
                    else None
                ),
            )
        elif event.event_type == "cancel_order":
            engine.cancel_order(str(payload["order_id"]))
        elif event.event_type == "finish":
            engine.finish()
        else:
            raise ValueError(f"Unknown persisted simulation event: {event.event_type}")
    return engine


def append_event(
    db: Session,
    simulation: SimulationSession,
    event_type: str,
    payload: dict[str, Any] | None = None,
) -> None:
    sequence = db.scalar(
        select(func.coalesce(func.max(SessionEvent.sequence), 0)).where(
            SessionEvent.session_id == simulation.id
        )
    )
    db.add(
        SessionEvent(
            session_id=simulation.id,
            sequence=int(sequence or 0) + 1,
            event_type=event_type,
            payload=payload or {},
        )
    )


def persist_engine_state(
    db: Session,
    simulation: SimulationSession,
    engine: HistoricalSimulation,
    idempotency: tuple[str, str] | None = None,
) -> None:
    old_orders = {
        row.engine_order_id: (row.idempotency_key, row.request_hash)
        for row in db.scalars(
            select(OrderRecord).where(OrderRecord.session_id == simulation.id)
        )
    }
    db.execute(
        delete(ExecutionRecord).where(ExecutionRecord.session_id == simulation.id)
    )
    db.execute(delete(SnapshotRecord).where(SnapshotRecord.session_id == simulation.id))
    db.execute(delete(PositionRecord).where(PositionRecord.session_id == simulation.id))
    db.execute(delete(OrderRecord).where(OrderRecord.session_id == simulation.id))

    orders = engine.orders
    for order in orders:
        key, request_hash = old_orders.get(order.order_id, (None, None))
        if idempotency is not None and order is orders[-1]:
            key, request_hash = idempotency
        db.add(
            OrderRecord(
                session_id=simulation.id,
                engine_order_id=order.order_id,
                idempotency_key=key,
                request_hash=request_hash,
                instrument_key=order.instrument_key,
                side=order.side.value,
                order_type=order.order_type.value,
                quantity=order.quantity,
                status=order.status.value,
                submitted_at=order.submitted_at,
                payload=order.model_dump(mode="json"),
            )
        )
    db.flush()
    for execution in engine.executions:
        db.add(
            ExecutionRecord(
                session_id=simulation.id,
                engine_order_id=execution.order_id,
                engine_execution_id=execution.execution_id,
                instrument_key=execution.instrument_key,
                executed_at=execution.executed_at,
                side=execution.side.value,
                quantity=execution.quantity,
                price=execution.price,
                fee=execution.fee,
                slippage=execution.slippage,
            )
        )
    for position in engine.positions:
        db.add(
            PositionRecord(
                session_id=simulation.id,
                instrument_key=position.instrument_key,
                quantity=position.quantity,
                average_cost=position.average_cost,
            )
        )
    for snapshot in engine.snapshots:
        db.add(
            SnapshotRecord(
                session_id=simulation.id,
                trade_date=snapshot.trade_date,
                cash=snapshot.cash,
                market_value=snapshot.market_value,
                equity=snapshot.equity,
                realized_pnl=snapshot.realized_pnl,
                unrealized_pnl=snapshot.unrealized_pnl,
                daily_return=snapshot.daily_return,
                missing_instruments=list(snapshot.missing_instruments),
                positions=[
                    position.model_dump(mode="json") for position in snapshot.positions
                ],
            )
        )
    simulation.status = engine.status.value
    simulation.current_date = engine.current_date
    simulation.version += 1
    simulation.updated_at = utc_now()


def session_summary(
    simulation: SimulationSession,
    engine: HistoricalSimulation,
    *,
    include_instruments: bool = True,
) -> dict[str, Any]:
    latest = engine.snapshots[-1] if engine.snapshots else None
    return {
        "id": simulation.id,
        "portfolio_id": simulation.portfolio_id,
        "dataset_path": simulation.dataset_path,
        "dataset_version": simulation.dataset_version,
        "status": engine.status.value,
        "current_date": engine.current_date,
        "config": engine.config.model_dump(mode="json"),
        "instruments": (
            [
                instrument.model_dump(mode="json")
                for instrument in engine.instruments
            ]
            if include_instruments
            else []
        ),
        "metrics": engine.metrics.model_dump(mode="json"),
        "positions": [position.model_dump(mode="json") for position in engine.positions],
        "current_market_data": {
            key: bar.model_dump(mode="json")
            for key, bar in engine.current_market_data.items()
        },
        "daily_returns": (
            {
                key: str(value) if value is not None else None
                for key, value in engine.daily_returns.items()
            }
            if include_instruments
            else {}
        ),
        "latest_snapshot": latest.model_dump(mode="json") if latest else None,
        "version": simulation.version,
        "created_at": simulation.created_at,
        "updated_at": simulation.updated_at,
    }


def ownership_scoped_session(
    db: Session, session_id: UUID, user_id: UUID, *, lock: bool = False
) -> SimulationSession | None:
    statement = (
        select(SimulationSession)
        .join(
            Portfolio,
            SimulationSession.portfolio_id == Portfolio.id,
        )
        .where(
            SimulationSession.id == session_id,
            Portfolio.user_id == user_id,
        )
    )
    if lock:
        statement = statement.with_for_update()
    return db.scalar(statement)


def mutation_succeeded(
    db: Session,
    simulation: SimulationSession,
    event_type: str,
    engine: HistoricalSimulation,
    payload: dict[str, Any] | None = None,
    idempotency: tuple[str, str] | None = None,
) -> None:
    append_event(db, simulation, event_type, payload)
    persist_engine_state(db, simulation, engine, idempotency)
