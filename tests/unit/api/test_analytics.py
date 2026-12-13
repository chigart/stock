from datetime import date, datetime, timezone
from decimal import Decimal

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool

from stock_market_platform.api.analytics import (
    AnalyticsUnavailable,
    ClickHouseAnalytics,
    get_clickhouse_analytics,
)
from stock_market_platform.api.app import create_app
from stock_market_platform.api.config import (
    ApiSettings,
    ClickHouseReadSettings,
)
from stock_market_platform.api.database import create_session_factory
from stock_market_platform.api.models import Base


class _FakeAnalytics:
    def __init__(self) -> None:
        self.queries: list[tuple[str, str, dict[str, object], int, int]] = []
        self.fail = False

    def query_page(
        self,
        *,
        count_query: str,
        items_query: str,
        parameters: dict[str, object],
        limit: int,
        offset: int,
    ) -> tuple[list[tuple[object, ...]], int]:
        if self.fail:
            raise AnalyticsUnavailable("ClickHouse analytics query failed")
        self.queries.append((count_query, items_query, parameters, limit, offset))
        generated_at = datetime(2026, 1, 2, tzinfo=timezone.utc)
        if "mart_daily_market_performance_yearly" in items_query:
            return [
                (
                    date(2026, 1, 2),
                    "nasdaq",
                    "technology",
                    12,
                    7,
                    3,
                    2,
                    Decimal("0.125"),
                    Decimal("1000"),
                    Decimal("12000.50"),
                    generated_at,
                )
            ], 1
        if "mart_instrument_performance" in items_query:
            return [
                (
                    "instrument-a",
                    "nasdaq",
                    "technology",
                    "AAA",
                    date(2025, 1, 2),
                    date(2026, 1, 2),
                    Decimal("10"),
                    Decimal("12"),
                    Decimal("20"),
                    250,
                    Decimal("1000"),
                    Decimal("15"),
                    Decimal("8"),
                    generated_at,
                )
            ], 1
        return [
            (
                "instrument-a",
                date(2026, 1, 2),
                "nasdaq",
                "technology",
                "AAA",
                Decimal("100"),
                Decimal("1200.50"),
                generated_at,
            )
        ], 1


def _client(
    tmp_path,
    *,
    cors_allowed_origins: tuple[str, ...] = (),
) -> tuple[TestClient, Engine, _FakeAnalytics]:
    engine = create_engine(
        "sqlite+pysqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    factory = create_session_factory(engine)
    settings = ApiSettings(
        postgres_host="localhost",
        postgres_port=5432,
        postgres_database="test",
        postgres_user="test",
        postgres_password="test",
        data_lake_root=tmp_path,
        cors_allowed_origins=cors_allowed_origins,
    )
    app = create_app(settings, factory)
    analytics = _FakeAnalytics()
    app.dependency_overrides[get_clickhouse_analytics] = lambda: analytics
    return TestClient(app), engine, analytics


def _token(client: TestClient) -> str:
    registered = client.post(
        "/api/v1/auth/register",
        json={"email": "analytics@example.test", "password": "a-long-test-password"},
    )
    assert registered.status_code == 201
    response = client.post(
        "/api/v1/auth/login",
        json={"email": "analytics@example.test", "password": "a-long-test-password"},
    )
    assert response.status_code == 200
    return response.json()["access_token"]


def test_analytics_routes_require_auth_and_query_existing_marts(tmp_path) -> None:
    client, engine, analytics = _client(tmp_path)
    try:
        with client:
            assert (
                client.get(
                    "/api/v1/analytics/market-performance",
                    params={"start_date": "2026-01-02", "end_date": "2026-01-02"},
                ).status_code
                == 401
            )
            headers = {"Authorization": f"Bearer {_token(client)}"}
            market = client.get(
                "/api/v1/analytics/market-performance",
                headers=headers,
                params={
                    "start_date": "2026-01-02",
                    "end_date": "2026-01-02",
                    "category": "technology",
                    "limit": 1,
                },
            )
            instrument = client.get(
                "/api/v1/analytics/instrument-performance",
                headers=headers,
                params={"instrument_key": "instrument-a"},
            )
            volume = client.get(
                "/api/v1/analytics/trading-volume",
                headers=headers,
                params={
                    "start_date": "2026-01-02",
                    "end_date": "2026-01-02",
                    "instrument_key": "instrument-a",
                },
            )

        assert market.status_code == instrument.status_code == volume.status_code == 200
        assert market.json()["items"][0]["instrument_count"] == 12
        assert instrument.json()["items"][0]["period_return_pct"] == "20"
        assert volume.json()["items"][0]["volume"] == "100"
        assert len(analytics.queries) == 3
        assert all(
            "FINAL" in query[0] and "FINAL" in query[1] for query in analytics.queries
        )
        assert analytics.queries[0][2]["category"] == "technology"
        assert analytics.queries[0][3:] == (1, 0)
    finally:
        engine.dispose()


def test_analytics_date_range_is_bounded_before_query(tmp_path) -> None:
    client, engine, analytics = _client(tmp_path)
    try:
        with client:
            headers = {"Authorization": f"Bearer {_token(client)}"}
            response = client.get(
                "/api/v1/analytics/trading-volume",
                headers=headers,
                params={
                    "start_date": "2024-01-01",
                    "end_date": "2025-01-02",
                },
            )

        assert response.status_code == 422
        assert response.json()["error"]["code"] == "range_too_large"
        assert analytics.queries == []
    finally:
        engine.dispose()


def test_clickhouse_failure_isolated_from_operational_api(tmp_path) -> None:
    client, engine, analytics = _client(tmp_path)
    analytics.fail = True
    try:
        with client:
            headers = {"Authorization": f"Bearer {_token(client)}"}
            unavailable = client.get(
                "/api/v1/analytics/instrument-performance",
                headers=headers,
            )
            ready = client.get("/health/ready")
            portfolio = client.post(
                "/api/v1/portfolios",
                headers=headers,
                json={"name": "Still available", "starting_cash": "1000"},
            )

        assert unavailable.status_code == 503
        assert unavailable.json()["error"]["code"] == "analytics_unavailable"
        assert ready.status_code == 200
        assert portfolio.status_code == 201
    finally:
        engine.dispose()


def test_clickhouse_reader_settings_are_used_and_client_is_closed(monkeypatch) -> None:
    class _Result:
        def __init__(self, result_set: list[tuple[object, ...]]) -> None:
            self.result_set = result_set

    class _FakeClient:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict[str, object]]] = []
            self.closed = False

        def query(self, query: str, *, parameters: dict[str, object]):
            self.calls.append((query, parameters))
            return _Result([(2,)]) if query == "count" else _Result([("row",)])

        def close(self) -> None:
            self.closed = True

    import stock_market_platform.api.analytics as analytics_module

    client = _FakeClient()
    connection: dict[str, object] = {}

    def connect(**kwargs: object) -> _FakeClient:
        connection.update(kwargs)
        return client

    monkeypatch.setattr(analytics_module.clickhouse_connect, "get_client", connect)
    settings = ClickHouseReadSettings(
        host="clickhouse",
        http_port=8123,
        database="market_data",
        username="api_reader",
        password="reader-secret",
    )
    analytics = ClickHouseAnalytics(settings)
    rows, total = analytics.query_page(
        count_query="count",
        items_query="items",
        parameters={"category": "technology"},
        limit=10,
        offset=20,
    )

    assert connection["username"] == "api_reader"
    assert connection["password"] == "reader-secret"
    assert connection["database"] == "market_data"
    assert client.calls[1][1] == {
        "category": "technology",
        "limit": 10,
        "offset": 20,
    }
    assert rows == [("row",)]
    assert total == 2
    assert client.closed


def test_cors_allows_only_configured_frontend_origin(tmp_path) -> None:
    allowed_origin = "https://simulator.example.test"
    client, engine, _ = _client(
        tmp_path,
        cors_allowed_origins=(allowed_origin,),
    )
    try:
        with client:
            allowed = client.options(
                "/api/v1/analytics/instrument-performance",
                headers={
                    "Origin": allowed_origin,
                    "Access-Control-Request-Method": "GET",
                    "Access-Control-Request-Headers": "authorization",
                },
            )
            blocked = client.options(
                "/api/v1/analytics/instrument-performance",
                headers={
                    "Origin": "https://untrusted.example.test",
                    "Access-Control-Request-Method": "GET",
                },
            )

        assert allowed.status_code == 200
        assert allowed.headers["access-control-allow-origin"] == allowed_origin
        assert blocked.status_code == 400
        assert "access-control-allow-origin" not in blocked.headers
    finally:
        engine.dispose()
