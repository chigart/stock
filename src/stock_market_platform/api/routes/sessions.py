"""Historical dataset and simulation lifecycle routes."""

from datetime import date
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from stock_market_platform.api.common import (
    api_error,
    owned_portfolio,
    owned_session,
    rebuild_engine,
)
from stock_market_platform.api.config import ApiSettings
from stock_market_platform.api.database import get_db
from stock_market_platform.api.models import (
    Portfolio,
    SessionEvent,
    SimulationSession,
    User,
)
from stock_market_platform.api.schemas import (
    DatasetInspectionResponse,
    LifecycleResponse,
    PageResponse,
    QuickStartOptionsResponse,
    QuickStartPresetResponse,
    QuickStartRequest,
    SessionConfigure,
    SessionCreate,
    SessionListResponse,
    SessionResponse,
)
from stock_market_platform.api.security import get_current_user
from stock_market_platform.api.service import (
    append_event,
    inspect_dataset,
    persist_engine_state,
    session_summary,
)
from stock_market_platform.simulator.catalog import load_gold_game_catalog
from stock_market_platform.simulator.dataset import (
    HistoricalMarketData,
    load_gold_market_data,
    pre_session_history_start,
)
from stock_market_platform.simulator.engine import (
    HistoricalSimulation,
    SimulationStateError,
)
from stock_market_platform.simulator.game_catalog import (
    GAME_PRESETS,
    PrecompiledGameCatalog,
)
from stock_market_platform.simulator.gold_manifest import gold_manifest_version
from stock_market_platform.simulator.models import (
    DailyBar,
    DatasetInspection,
    SimulationConfig,
)

router = APIRouter(prefix="/api/v1", tags=["sessions"])

_DEFAULT_STARTING_CASH = Decimal("100000")


@router.get(
    "/sessions/{session_id}/market-data",
    response_model=PageResponse[DailyBar],
)
def session_market_data(
    session_id: UUID,
    request: Request,
    instrument_key: str = Query(min_length=1, max_length=256),
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    start_date: date | None = None,
    end_date: date | None = None,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    sort_order: Literal["asc", "desc"] = "asc",
) -> PageResponse[DailyBar]:
    simulation = owned_session(db, session_id, user.id)
    engine = rebuild_engine(db, simulation, request.app.state.settings)
    if start_date is not None and end_date is not None and start_date > end_date:
        raise api_error(
            "invalid_range", "start_date must be on or before end_date", 422
        )
    if instrument_key not in engine.config.instrument_keys:
        raise api_error(
            "instrument_not_found",
            "Instrument is not part of this simulation",
            status.HTTP_404_NOT_FOUND,
        )
    if end_date is not None and (
        engine.current_date is None or end_date > engine.current_date
    ):
        raise api_error(
            "future_market_data",
            "Market data cannot be requested after the current simulation date",
            422,
        )
    items = list(engine.market_history(instrument_key))
    if start_date is not None:
        items = [bar for bar in items if bar.trade_date >= start_date]
    if end_date is not None:
        items = [bar for bar in items if bar.trade_date <= end_date]
    if sort_order == "desc":
        items.reverse()
    total = len(items)
    return PageResponse[DailyBar](
        items=items[offset : offset + limit],
        limit=limit,
        offset=offset,
        total=total,
    )


def _validated_config(
    body: SessionCreate | SessionConfigure,
    settings: ApiSettings,
    starting_cash: Decimal,
    dataset_path: str | None,
    dataset_info: tuple[DatasetInspection, str] | None = None,
    market_data: HistoricalMarketData | None = None,
) -> tuple[SimulationConfig, str, str, HistoricalSimulation]:
    inspection, dataset_version = dataset_info or inspect_dataset(
        settings.data_lake_root, dataset_path
    )
    config = SimulationConfig(
        start_date=body.start_date,
        end_date=body.end_date,
        instrument_keys=body.instrument_keys,
        starting_cash=starting_cash,
        transaction_fee=body.transaction_fee,
        slippage_bps=body.slippage_bps,
        maximum_order_quantity=body.maximum_order_quantity,
        benchmark_instrument_key=body.benchmark_instrument_key,
    )
    coverages = {
        coverage.instrument.instrument_key: coverage
        for coverage in inspection.instruments
    }
    required_keys = config.instrument_keys
    if config.benchmark_instrument_key is not None:
        required_keys = (*required_keys, config.benchmark_instrument_key)
    for key in required_keys:
        coverage = coverages.get(key)
        if (
            coverage is None
            or coverage.last_date < config.start_date
            or coverage.first_date > config.end_date
        ):
            raise ValueError(f"Instrument {key} has no bars in the requested range")
    if market_data is None:
        market_data = load_gold_market_data(
            settings.data_lake_root,
            dataset_path=inspection.dataset_path,
            instrument_keys=tuple(dict.fromkeys(required_keys)),
            start_date=config.start_date,
            end_date=config.end_date,
            history_start_date=pre_session_history_start(config.start_date),
        )
    return (
        config,
        dataset_version,
        inspection.dataset_path,
        HistoricalSimulation(config, market_data),
    )


@router.get(
    "/datasets/inspect",
    response_model=DatasetInspectionResponse,
    tags=["datasets"],
    dependencies=[Depends(get_current_user)],
)
def dataset_inspection(
    request: Request,
    dataset_path: str | None = Query(default=None, min_length=1, max_length=1024),
) -> DatasetInspectionResponse:
    try:
        inspection, version = inspect_dataset(
            request.app.state.settings.data_lake_root,
            dataset_path,
        )
    except (OSError, ValueError) as error:
        raise api_error("invalid_dataset", str(error), 422) from error
    return DatasetInspectionResponse(
        inspection=inspection,
        dataset_version=version,
    )


def _quick_start_presets(
    inspection: DatasetInspection,
) -> list[QuickStartPresetResponse]:
    presets: list[QuickStartPresetResponse] = []
    for preset_id, preset in GAME_PRESETS.items():
        if (
            inspection.first_session > preset.start_date
            or inspection.last_session < preset.end_date
        ):
            continue
        instrument_count = sum(
            coverage.first_date <= preset.end_date
            and coverage.last_date >= preset.start_date
            for coverage in inspection.instruments
        )
        if instrument_count:
            presets.append(
                QuickStartPresetResponse(
                    id=preset_id,
                    title=preset.title,
                    description=preset.description,
                    start_date=preset.start_date,
                    end_date=preset.end_date,
                    instrument_count=instrument_count,
                )
            )
    return presets


@router.get(
    "/sessions/quick-start-options",
    response_model=QuickStartOptionsResponse,
)
def quick_start_options(
    request: Request,
    user: User = Depends(get_current_user),
) -> QuickStartOptionsResponse:
    try:
        catalog, version = load_gold_game_catalog(
            request.app.state.settings.data_lake_root
        )
    except (OSError, ValueError) as error:
        raise api_error("invalid_dataset", str(error), 422) from error
    inspection = catalog.inspection
    if inspection is None:
        raise api_error(
            "no_supported_periods",
            "The historical dataset does not cover any built-in game period",
            422,
        )
    presets = _quick_start_presets(inspection)
    if not presets:
        raise api_error(
            "no_supported_periods",
            "The historical dataset does not cover any built-in game period",
            422,
        )
    default_preset = max(presets, key=lambda preset: preset.end_date)
    return QuickStartOptionsResponse(
        dataset_version=version,
        default_preset_id=default_preset.id,
        presets=presets,
    )


@router.post(
    "/sessions/quick-start",
    response_model=SessionResponse,
    status_code=status.HTTP_201_CREATED,
)
def quick_start_session(
    body: QuickStartRequest,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    try:
        catalog, dataset_version = load_gold_game_catalog(
            request.app.state.settings.data_lake_root
        )
        inspection = catalog.inspection
        if inspection is None:
            raise ValueError("The historical dataset contains no game data")
        presets = {
            preset.id: preset for preset in _quick_start_presets(inspection)
        }
        preset = presets.get(body.preset_id)
        if preset is None:
            raise ValueError("The selected historical period is not available")
        instrument_keys = catalog.preset_rankings.get(preset.id, ())
        market_data = load_gold_market_data(
            request.app.state.settings.data_lake_root,
            dataset_path=catalog.dataset_path,
            instrument_keys=instrument_keys,
            start_date=preset.start_date,
            end_date=preset.end_date,
            history_start_date=pre_session_history_start(preset.start_date),
            allow_missing_coverage=True,
        )
        instrument_keys = tuple(
            key for key in instrument_keys if key in market_data.instruments
        )
        if not instrument_keys:
            raise ValueError("The selected period has no available market bars")
        if body.portfolio_id is not None:
            portfolio = owned_portfolio(db, body.portfolio_id, user.id)
        else:
            portfolio = db.scalar(
                select(Portfolio)
                .where(Portfolio.user_id == user.id)
                .order_by(Portfolio.created_at, Portfolio.id)
                .limit(1)
            )
            if portfolio is None:
                portfolio = Portfolio(
                    user_id=user.id,
                    name="Starter Portfolio",
                    starting_cash=_DEFAULT_STARTING_CASH,
                )
                db.add(portfolio)
                db.flush()
        create_body = SessionCreate(
            portfolio_id=portfolio.id,
            dataset_path=inspection.dataset_path,
            start_date=preset.start_date,
            end_date=preset.end_date,
            instrument_keys=instrument_keys,
        )
        config, _, canonical_dataset_path, engine = _validated_config(
            create_body,
            request.app.state.settings,
            portfolio.starting_cash,
            inspection.dataset_path,
            dataset_info=(inspection, dataset_version),
            market_data=market_data,
        )
    except (OSError, ValueError) as error:
        raise api_error("invalid_simulation", str(error), 422) from error

    simulation = SimulationSession(
        portfolio_id=portfolio.id,
        dataset_path=canonical_dataset_path,
        dataset_version=dataset_version,
        config=config.model_dump(mode="json"),
    )
    db.add(simulation)
    db.flush()
    engine.start()
    append_event(db, simulation, "start")
    db.flush()
    engine.advance()
    append_event(db, simulation, "advance")
    persist_engine_state(db, simulation, engine)
    db.commit()
    db.refresh(simulation)
    return session_summary(simulation, engine)


@router.post(
    "/sessions",
    response_model=SessionResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_session(
    body: SessionCreate,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    portfolio = owned_portfolio(db, body.portfolio_id, user.id)
    try:
        config, dataset_version, canonical_dataset_path, engine = _validated_config(
            body,
            request.app.state.settings,
            portfolio.starting_cash,
            body.dataset_path,
        )
    except (OSError, ValueError) as error:
        raise api_error("invalid_simulation", str(error), 422) from error
    portfolio = owned_portfolio(db, portfolio.id, user.id, lock=True)
    if portfolio.starting_cash != config.starting_cash:
        raise api_error(
            "portfolio_changed",
            "Portfolio starting cash changed; retry session creation",
            409,
        )
    simulation = SimulationSession(
        portfolio_id=portfolio.id,
        dataset_path=canonical_dataset_path,
        dataset_version=dataset_version,
        config=config.model_dump(mode="json"),
    )
    db.add(simulation)
    db.commit()
    db.refresh(simulation)
    return session_summary(simulation, engine)


@router.get("/sessions", response_model=PageResponse[SessionListResponse])
def list_sessions(
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session_status: str | None = Query(
        default=None,
        pattern="^(created|running|paused|finished)$",
        alias="status",
    ),
    sort_order: Literal["asc", "desc"] = "desc",
) -> PageResponse[SessionListResponse]:
    predicate = Portfolio.user_id == user.id
    session_predicate = SimulationSession.status == session_status if session_status else None
    if session_predicate is not None:
        predicate = predicate & session_predicate
    total = int(
        db.scalar(
            select(func.count())
            .select_from(SimulationSession)
            .join(Portfolio)
            .where(predicate)
        )
        or 0
    )
    rows = list(
        db.scalars(
            select(SimulationSession)
            .join(Portfolio)
            .where(predicate)
            .order_by(
                SimulationSession.created_at.desc()
                if sort_order == "desc"
                else SimulationSession.created_at.asc()
            )
            .offset(offset)
            .limit(limit)
        )
    )
    if not rows:
        return PageResponse[SessionListResponse](
            items=[],
            limit=limit,
            offset=offset,
            total=total,
        )
    items: list[SessionListResponse] = []
    try:
        current_dataset_version = gold_manifest_version(
            request.app.state.settings.data_lake_root
        )
    except ValueError:
        current_dataset_version = None
    catalogs: dict[str, PrecompiledGameCatalog] = {}

    for row in rows:
        if (
            current_dataset_version is None
            or row.dataset_version != current_dataset_version
        ):
            items.append(
                SessionListResponse(
                    id=row.id,
                    portfolio_id=row.portfolio_id,
                    dataset_path=row.dataset_path,
                    dataset_version=row.dataset_version,
                    status=row.status,
                    current_date=row.current_date,
                    config=None,
                    simulation_available=False,
                    version=row.version,
                    created_at=row.created_at,
                    updated_at=row.updated_at,
                )
            )
            continue
        if row.dataset_path not in catalogs:
            try:
                catalogs[row.dataset_path], _ = load_gold_game_catalog(
                    request.app.state.settings.data_lake_root,
                    dataset_path=row.dataset_path,
                )
            except ValueError as error:
                raise api_error("invalid_dataset", str(error), 422) from error
        catalog = catalogs[row.dataset_path]
        if catalog.inspection is None:
            raise api_error(
                "invalid_dataset",
                "The precompiled Gold game catalog has no instrument metadata",
                422,
            )
        config = SimulationConfig.model_validate(row.config)
        available_instruments = {
            coverage.instrument.instrument_key: coverage.instrument
            for coverage in catalog.inspection.instruments
        }
        items.append(
            SessionListResponse(
                id=row.id,
                portfolio_id=row.portfolio_id,
                dataset_path=row.dataset_path,
                dataset_version=row.dataset_version,
                status=row.status,
                current_date=row.current_date,
                config=config,
                instruments=[
                    available_instruments[key]
                    for key in config.instrument_keys
                    if key in available_instruments
                ],
                simulation_available=True,
                version=row.version,
                created_at=row.created_at,
                updated_at=row.updated_at,
            )
        )
    return PageResponse[SessionListResponse](
        items=items,
        limit=limit,
        offset=offset,
        total=total,
    )


@router.get("/sessions/{session_id}", response_model=SessionResponse)
def get_session(
    session_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    simulation = owned_session(db, session_id, user.id)
    engine = rebuild_engine(db, simulation, request.app.state.settings)
    return session_summary(simulation, engine)


@router.post("/sessions/{session_id}/configure", response_model=SessionResponse)
def configure_session(
    session_id: UUID,
    body: SessionConfigure,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    simulation = owned_session(db, session_id, user.id, lock=True)
    if simulation.status != "created" or db.scalar(
        select(SessionEvent.id)
        .where(SessionEvent.session_id == simulation.id)
        .limit(1)
    ):
        raise api_error(
            "invalid_state", "Only an unstarted session can be configured", 409
        )
    portfolio = owned_portfolio(db, simulation.portfolio_id, user.id)
    try:
        config, dataset_version, _, engine = _validated_config(
            body,
            request.app.state.settings,
            portfolio.starting_cash,
            simulation.dataset_path,
        )
    except (OSError, ValueError) as error:
        raise api_error("invalid_simulation", str(error), 422) from error
    if dataset_version != simulation.dataset_version:
        raise api_error(
            "dataset_version_changed",
            "The dataset manifest changed; create a new simulation session",
            409,
        )
    simulation.config = config.model_dump(mode="json")
    simulation.version += 1
    db.commit()
    return session_summary(simulation, engine)


def _lifecycle(
    operation: str,
    session_id: UUID,
    request: Request,
    user: User,
    db: Session,
) -> dict[str, Any]:
    simulation = owned_session(db, session_id, user.id, lock=True)
    engine = rebuild_engine(db, simulation, request.app.state.settings)
    try:
        result = getattr(engine, operation)()
    except SimulationStateError as error:
        raise api_error("invalid_state", str(error), 409) from error
    append_event(db, simulation, operation)
    persist_engine_state(db, simulation, engine)
    db.commit()
    response: dict[str, Any] = {"session": session_summary(simulation, engine)}
    if operation == "advance":
        response["result"] = result.model_dump(mode="json")
    return response


@router.post("/sessions/{session_id}/start", response_model=LifecycleResponse)
def start_session(
    session_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _lifecycle("start", session_id, request, user, db)


@router.post("/sessions/{session_id}/pause", response_model=LifecycleResponse)
def pause_session(
    session_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _lifecycle("pause", session_id, request, user, db)


@router.post("/sessions/{session_id}/resume", response_model=LifecycleResponse)
def resume_session(
    session_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _lifecycle("resume", session_id, request, user, db)


@router.post("/sessions/{session_id}/advance", response_model=LifecycleResponse)
def advance_session(
    session_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _lifecycle("advance", session_id, request, user, db)


@router.post("/sessions/{session_id}/finish", response_model=LifecycleResponse)
def finish_session(
    session_id: UUID,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return _lifecycle("finish", session_id, request, user, db)
