"""FastAPI application factory and process-level observability."""

import json
import logging
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, make_asgi_app
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session
from starlette.exceptions import HTTPException as StarletteHTTPException

from stock_market_platform.api.analytics import ClickHouseAnalytics
from stock_market_platform.api.auth import router as auth_router
from stock_market_platform.api.config import (
    ApiSettings,
    load_api_settings,
    load_cors_allowed_origins,
)
from stock_market_platform.api.database import (
    create_database_engine,
    create_session_factory,
    get_db,
)
from stock_market_platform.api.routes.analytics import router as analytics_router
from stock_market_platform.api.routes.orders import router as orders_router
from stock_market_platform.api.routes.portfolios import router as portfolios_router
from stock_market_platform.api.routes.sessions import router as sessions_router

logger = logging.getLogger(__name__)
API_REQUESTS = Counter(
    "stock_api_requests_total",
    "API requests by route and response status.",
    ("method", "route", "status"),
)
API_REQUEST_DURATION = Histogram(
    "stock_api_request_duration_seconds",
    "API request duration by route.",
    ("method", "route"),
)


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in ("http_method", "route", "status_code", "duration_seconds"):
            value = getattr(record, field, None)
            if value is not None:
                payload[field] = value
        return json.dumps(payload, separators=(",", ":"))


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(_JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


def create_app(
    settings: ApiSettings | None = None,
    session_factory: Callable[[], Session] | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        _configure_logging()
        configured = settings or load_api_settings()
        application.state.settings = configured
        application.state.clickhouse_analytics = ClickHouseAnalytics(
            configured.clickhouse_read
        )
        if session_factory is None:
            engine = create_database_engine(configured)
            application.state.session_factory = create_session_factory(engine)
            application.state.database_engine = engine
        else:
            application.state.session_factory = session_factory
            application.state.database_engine = None
        logger.info("API process started")
        try:
            yield
        finally:
            database_engine = application.state.database_engine
            if database_engine is not None:
                database_engine.dispose()
            logger.info("API process stopped")

    application = FastAPI(
        title="Stock Market Simulation API",
        version="1.0.0",
        description="Local API for deterministic historical trading simulations.",
        lifespan=lifespan,
    )
    cors_allowed_origins = (
        settings.cors_allowed_origins
        if settings is not None
        else load_cors_allowed_origins()
    )
    if cors_allowed_origins:
        application.add_middleware(
            CORSMiddleware,
            allow_origins=list(cors_allowed_origins),
            allow_credentials=False,
            allow_methods=["GET", "POST", "PATCH", "DELETE"],
            allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
        )
    application.include_router(auth_router)
    application.include_router(portfolios_router)
    application.include_router(sessions_router)
    application.include_router(orders_router)
    application.include_router(analytics_router)

    @application.middleware("http")
    async def observe_request(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - started
        route = request.scope.get("route")
        route_name = getattr(route, "path", "unmatched")
        API_REQUESTS.labels(
            request.method, route_name, str(response.status_code)
        ).inc()
        API_REQUEST_DURATION.labels(request.method, route_name).observe(duration)
        logger.info(
            "API request completed",
            extra={
                "http_method": request.method,
                "route": route_name,
                "status_code": response.status_code,
                "duration_seconds": duration,
            },
        )
        return response

    @application.exception_handler(StarletteHTTPException)
    @application.exception_handler(HTTPException)
    async def http_error_handler(
        request: Request,
        error: HTTPException,
    ) -> JSONResponse:
        detail = error.detail
        if not isinstance(detail, dict) or "code" not in detail:
            detail = {"code": "request_error", "message": str(detail)}
        return JSONResponse(
            status_code=error.status_code,
            content={"error": detail},
            headers=error.headers,
        )

    @application.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request,
        error: RequestValidationError,
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={
                "error": {
                    "code": "validation_error",
                    "message": "Request validation failed",
                    "details": jsonable_encoder(error.errors()),
                }
            },
        )

    @application.get("/health/live", tags=["health"])
    def liveness() -> dict[str, str]:
        return {"status": "live"}

    @application.get("/health/ready", tags=["health"])
    def readiness(db: Session = Depends(get_db)) -> dict[str, str]:
        try:
            db.execute(text("SELECT 1"))
        except SQLAlchemyError as error:
            logger.exception("Database readiness check failed")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={
                    "code": "database_unavailable",
                    "message": "PostgreSQL is unavailable",
                },
            ) from error
        return {"status": "ready"}

    application.mount("/metrics", make_asgi_app(), name="metrics")
    return application


app = create_app()
