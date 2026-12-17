from datetime import date
from decimal import Decimal

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool

from stock_market_platform.api import common as api_common
from stock_market_platform.api.app import create_app
from stock_market_platform.api.config import ApiSettings
from stock_market_platform.api.database import create_session_factory
from stock_market_platform.api.models import Base
from stock_market_platform.api.routes import sessions as session_routes
from tests.unit.simulator.conftest import make_bar, write_gold


def _client(
    tmp_path, *, with_dataset: bool = False
) -> tuple[TestClient, Engine, FastAPI]:
    database_engine = create_engine(
        "sqlite+pysqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(database_engine)
    factory = create_session_factory(database_engine)
    if with_dataset:
        write_gold(
            tmp_path,
            [
                make_bar("key-a", date(2020, 1, 2), open_price="10", close="10"),
                make_bar("key-a", date(2020, 1, 3), open_price="12", close="12"),
                make_bar("key-a", date(2020, 1, 6), open_price="9", close="9"),
            ],
        )
    settings = ApiSettings(
        postgres_host="localhost",
        postgres_port=5432,
        postgres_database="test",
        postgres_user="test",
        postgres_password="test",
        data_lake_root=tmp_path,
    )
    app = create_app(settings, factory)
    return TestClient(app), database_engine, app


def _register_and_login(client: TestClient, email: str) -> str:
    registered = client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": "a-long-test-password"},
    )
    assert registered.status_code == 201
    response = client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": "a-long-test-password"},
    )
    assert response.status_code == 200
    return response.json()["access_token"]


def test_opaque_token_logout_and_portfolio_ownership(tmp_path) -> None:
    client, database_engine, _ = _client(tmp_path)
    try:
        with client:
            invalid_registration = client.post(
                "/api/v1/auth/register",
                json={"email": "invalid@example.test", "password": "short"},
            )
            assert invalid_registration.status_code == 422
            assert (
                invalid_registration.json()["error"]["code"] == "validation_error"
            )
            missing_route = client.get("/route-does-not-exist")
            assert missing_route.status_code == 404
            assert missing_route.json()["error"]["code"] == "request_error"

            owner_token = _register_and_login(client, "Owner@Example.test")
            other_token = _register_and_login(client, "other@example.test")
            owner_headers = {"Authorization": f"Bearer {owner_token}"}
            other_headers = {"Authorization": f"Bearer {other_token}"}

            portfolio = client.post(
                "/api/v1/portfolios",
                headers=owner_headers,
                json={"name": "Primary", "starting_cash": "25000.00"},
            )
            assert portfolio.status_code == 201
            portfolio_id = portfolio.json()["id"]
            assert Decimal(portfolio.json()["equity"]) == Decimal("25000.00")

            updated = client.patch(
                f"/api/v1/portfolios/{portfolio_id}",
                headers=owner_headers,
                json={"name": "Renamed", "starting_cash": "30000"},
            )
            assert updated.status_code == 200
            assert updated.json()["name"] == "Renamed"
            assert Decimal(updated.json()["starting_cash"]) == Decimal("30000")

            denied = client.get(
                f"/api/v1/portfolios/{portfolio_id}",
                headers=other_headers,
            )
            assert denied.status_code == 404
            assert denied.json()["error"]["code"] == "not_found"

            deleted = client.delete(
                f"/api/v1/portfolios/{portfolio_id}",
                headers=owner_headers,
            )
            assert deleted.status_code == 204
            assert client.get(
                f"/api/v1/portfolios/{portfolio_id}",
                headers=owner_headers,
            ).status_code == 404

            logged_out = client.post("/api/v1/auth/logout", headers=owner_headers)
            assert logged_out.status_code == 204
            assert client.get("/api/v1/auth/me", headers=owner_headers).status_code == 401
    finally:
        database_engine.dispose()


def test_simulation_events_rebuild_and_order_idempotency(tmp_path) -> None:
    client, database_engine, app = _client(tmp_path, with_dataset=True)
    try:
        with client:
            token = _register_and_login(client, "trader@example.test")
            headers = {"Authorization": f"Bearer {token}"}
            portfolio_response = client.post(
                "/api/v1/portfolios",
                headers=headers,
                json={"name": "Replay", "starting_cash": "1000"},
            )
            portfolio_id = portfolio_response.json()["id"]
            created = client.post(
                "/api/v1/sessions",
                headers=headers,
                json={
                    "portfolio_id": portfolio_id,
                    "start_date": "2020-01-02",
                    "end_date": "2020-01-06",
                    "instrument_keys": ["key-a"],
                },
            )
            assert created.status_code == 201, created.text
            session_id = created.json()["id"]
            assert created.json()["dataset_version"]
            no_history_before_start = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={"instrument_key": "key-a"},
            )
            assert no_history_before_start.status_code == 200
            assert no_history_before_start.json()["items"] == []

            configured = client.post(
                f"/api/v1/sessions/{session_id}/configure",
                headers=headers,
                json={
                    "start_date": "2020-01-02",
                    "end_date": "2020-01-06",
                    "instrument_keys": ["key-a"],
                    "transaction_fee": "1.25",
                },
            )
            assert configured.status_code == 200, configured.text
            assert configured.json()["config"]["transaction_fee"] == "1.25"

            started = client.post(
                f"/api/v1/sessions/{session_id}/start", headers=headers
            )
            assert started.status_code == 200, started.text
            no_history_before_advance = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={"instrument_key": "key-a"},
            )
            assert no_history_before_advance.json()["items"] == []
            order_body = {
                "instrument_key": "key-a",
                "side": "buy",
                "order_type": "market",
                "quantity": 2,
            }
            order_headers = {**headers, "Idempotency-Key": "order-once"}
            first_order = client.post(
                f"/api/v1/sessions/{session_id}/orders",
                headers=order_headers,
                json=order_body,
            )
            repeated_order = client.post(
                f"/api/v1/sessions/{session_id}/orders",
                headers=order_headers,
                json=order_body,
            )
            assert first_order.status_code == 201, first_order.text
            assert repeated_order.status_code == 201
            assert repeated_order.json()["id"] == first_order.json()["id"]
            assert client.get(
                f"/api/v1/sessions/{session_id}/orders",
                headers=headers,
            ).json()["total"] == 1

            conflict = client.post(
                f"/api/v1/sessions/{session_id}/orders",
                headers=order_headers,
                json={**order_body, "quantity": 3},
            )
            assert conflict.status_code == 409
            assert conflict.json()["error"]["code"] == "idempotency_conflict"

            advanced = client.post(
                f"/api/v1/sessions/{session_id}/advance", headers=headers
            )
            assert advanced.status_code == 200, advanced.text
            assert advanced.json()["result"]["executions"][0]["quantity"] == 2
            recovered = client.get(
                f"/api/v1/sessions/{session_id}", headers=headers
            )
            assert recovered.status_code == 200, recovered.text
            assert recovered.json()["current_date"] == "2020-01-02"
            assert recovered.json()["positions"][0]["quantity"] == 2
            assert Decimal(recovered.json()["latest_snapshot"]["cash"]) == Decimal(
                "978.75"
            )
            assert Decimal(
                recovered.json()["current_market_data"]["key-a"]["close"]
            ) == Decimal("10")
            observed_history = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={"instrument_key": "key-a"},
            )
            assert observed_history.status_code == 200
            assert [bar["trade_date"] for bar in observed_history.json()["items"]] == [
                "2020-01-02"
            ]
            future_history = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={
                    "instrument_key": "key-a",
                    "end_date": "2020-01-03",
                },
            )
            assert future_history.status_code == 422
            assert future_history.json()["error"]["code"] == "future_market_data"

            restarted_app = create_app(
                app.state.settings,
                app.state.session_factory,
            )
            with TestClient(restarted_app) as restarted_client:
                recovered_after_restart = restarted_client.get(
                    f"/api/v1/sessions/{session_id}",
                    headers=headers,
                )
                assert recovered_after_restart.status_code == 200
                assert (
                    recovered_after_restart.json()["current_date"] == "2020-01-02"
                )
                assert recovered_after_restart.json()["positions"][0]["quantity"] == 2

            snapshots = client.get(
                f"/api/v1/sessions/{session_id}/snapshots?limit=1",
                headers=headers,
            )
            assert snapshots.status_code == 200
            assert snapshots.json()["total"] == 1
            assert Decimal(snapshots.json()["items"][0]["equity"]) == Decimal(
                "998.75"
            )
            advanced_again = client.post(
                f"/api/v1/sessions/{session_id}/advance", headers=headers
            )
            assert advanced_again.status_code == 200
            recent_bars = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={
                    "instrument_key": "key-a",
                    "limit": 1,
                    "sort_order": "desc",
                },
            )
            assert recent_bars.status_code == 200
            assert recent_bars.json()["total"] == 2
            assert recent_bars.json()["items"][0]["trade_date"] == "2020-01-03"
            future_bar = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={
                    "instrument_key": "key-a",
                    "end_date": "2020-01-06",
                },
            )
            assert future_bar.status_code == 422
            assert future_bar.json()["error"]["code"] == "future_market_data"
    finally:
        database_engine.dispose()


def test_market_history_includes_pre_session_context_without_advancing_clock(
    tmp_path,
) -> None:
    client, database_engine, _ = _client(tmp_path)
    write_gold(
        tmp_path,
        [
            make_bar("key-a", date(2019, 12, 4), close="10"),
            make_bar(
                "key-a",
                date(2020, 1, 2),
                open_price="19",
                high="21",
                low="18",
                close="20",
            ),
            make_bar("key-a", date(2020, 1, 6)),
            make_bar(
                "key-b",
                date(2020, 1, 2),
                open_price="19",
                high="21",
                low="18",
                close="20",
            ),
            make_bar(
                "key-b",
                date(2020, 1, 3),
                open_price="21",
                high="23",
                low="20",
                close="22",
            ),
        ],
    )
    try:
        with client:
            token = _register_and_login(client, "history@example.test")
            headers = {"Authorization": f"Bearer {token}"}
            portfolio = client.post(
                "/api/v1/portfolios",
                headers=headers,
                json={"name": "History", "starting_cash": "1000"},
            )
            created = client.post(
                "/api/v1/sessions",
                headers=headers,
                json={
                    "portfolio_id": portfolio.json()["id"],
                    "start_date": "2020-01-03",
                    "end_date": "2020-01-06",
                    "instrument_keys": ["key-a", "key-b"],
                },
            )
            assert created.status_code == 201, created.text
            session_id = created.json()["id"]
            started = client.post(
                f"/api/v1/sessions/{session_id}/start",
                headers=headers,
            )
            assert started.status_code == 200, started.text
            advanced = client.post(
                f"/api/v1/sessions/{session_id}/advance",
                headers=headers,
            )
            assert advanced.status_code == 200, advanced.text

            history = client.get(
                f"/api/v1/sessions/{session_id}/market-data",
                headers=headers,
                params={"instrument_key": "key-a", "limit": 1000},
            )
            assert history.status_code == 200, history.text
            assert [bar["trade_date"] for bar in history.json()["items"]] == [
                "2019-12-04",
                "2020-01-02",
            ]
            recovered = client.get(
                f"/api/v1/sessions/{session_id}",
                headers=headers,
            )
            assert recovered.status_code == 200, recovered.text
            assert recovered.json()["current_date"] == "2020-01-03"
            assert recovered.json()["daily_returns"]["key-a"] is None
            assert Decimal(recovered.json()["daily_returns"]["key-b"]) == Decimal("0.1")
    finally:
        database_engine.dispose()


def test_quick_start_creates_starter_portfolio_and_running_game(
    tmp_path,
    monkeypatch,
) -> None:
    client, database_engine, _ = _client(tmp_path, with_dataset=True)
    try:
        write_gold(
            tmp_path,
            [
                make_bar("key-a", date(2000, 3, 10)),
                make_bar("key-a", date(2002, 10, 9)),
                make_bar("key-a", date(2007, 10, 9)),
                make_bar("key-a", date(2009, 3, 9)),
                make_bar("key-a", date(2020, 2, 20)),
                make_bar("key-a", date(2020, 8, 3)),
                make_bar("key-b", date(2020, 2, 20), volume="10000"),
                make_bar("key-b", date(2020, 8, 3), volume="10000"),
                make_bar("key-sparse", date(2019, 12, 31)),
                make_bar("key-sparse", date(2020, 8, 4)),
            ],
        )
        with client:
            token = _register_and_login(client, "quickstart@example.test")
            headers = {"Authorization": f"Bearer {token}"}
            options = client.get(
                "/api/v1/sessions/quick-start-options",
                headers=headers,
            )
            assert options.status_code == 200, options.text
            assert [preset["id"] for preset in options.json()["presets"]] == [
                "dotcom",
                "financial_crisis",
                "covid_crash",
            ]
            assert options.json()["default_preset_id"] == "covid_crash"

            started = client.post(
                "/api/v1/sessions/quick-start",
                headers=headers,
                json={"preset_id": "covid_crash"},
            )
            assert started.status_code == 201, started.text
            session = started.json()
            assert session["status"] == "running"
            assert session["current_date"] == "2020-02-20"
            assert session["config"]["instrument_keys"] == ["key-b", "key-a"]
            assert session["instruments"][0]["symbol"] == "KEY-B"

            def unexpected_rebuild(*args, **kwargs):
                raise AssertionError("Lobby endpoints must not reconstruct engines")

            with monkeypatch.context() as patch:
                patch.setattr(session_routes, "rebuild_engine", unexpected_rebuild)
                patch.setattr(api_common, "rebuild_engine", unexpected_rebuild)
                portfolios = client.get("/api/v1/portfolios", headers=headers)
                sessions = client.get("/api/v1/sessions", headers=headers)
            assert portfolios.status_code == 200
            assert len(portfolios.json()) == 1
            assert portfolios.json()[0]["name"] == "Starter Portfolio"
            assert Decimal(portfolios.json()[0]["starting_cash"]) == Decimal("100000")
            assert Decimal(portfolios.json()[0]["equity"]) == Decimal("100000")
            assert sessions.status_code == 200
            assert sessions.json()["items"][0]["id"] == session["id"]
            assert sessions.json()["items"][0]["instruments"][0]["symbol"] == "KEY-B"

            recovered = client.get(
                f"/api/v1/sessions/{session['id']}",
                headers=headers,
            )
            assert recovered.status_code == 200, recovered.text
            assert recovered.json()["current_date"] == "2020-02-20"
            assert recovered.json()["status"] == "running"

            manifest = tmp_path / "manifest.json"
            manifest.write_bytes(manifest.read_bytes() + b"\n")
            portfolios_after_change = client.get(
                "/api/v1/portfolios",
                headers=headers,
            )
            assert portfolios_after_change.status_code == 200
            assert portfolios_after_change.json()[0]["simulation_available"] is False
            assert portfolios_after_change.json()[0]["equity"] is None

            sessions_after_change = client.get(
                "/api/v1/sessions",
                headers=headers,
            )
            assert sessions_after_change.status_code == 200
            assert sessions_after_change.json()["items"][0]["simulation_available"] is False

            performance_after_change = client.get(
                f"/api/v1/portfolios/{session['portfolio_id']}/performance",
                headers=headers,
            )
            assert performance_after_change.status_code == 200
            assert performance_after_change.json()["simulation_available"] is False

            restarted = client.post(
                "/api/v1/sessions/quick-start",
                headers=headers,
                json={"preset_id": "covid_crash"},
            )
            assert restarted.status_code == 201, restarted.text
            assert restarted.json()["dataset_version"] != session["dataset_version"]

            sessions_after_restart = client.get(
                "/api/v1/sessions",
                headers=headers,
            )
            assert sessions_after_restart.status_code == 200
            availability = {
                item["id"]: item["simulation_available"]
                for item in sessions_after_restart.json()["items"]
            }
            assert availability[session["id"]] is False
            assert availability[restarted.json()["id"]] is True
    finally:
        database_engine.dispose()


def test_pinned_gold_manifest_change_makes_session_unavailable(tmp_path) -> None:
    client, database_engine, _ = _client(tmp_path, with_dataset=True)
    try:
        with client:
            token = _register_and_login(client, "versioned@example.test")
            headers = {"Authorization": f"Bearer {token}"}
            portfolio = client.post(
                "/api/v1/portfolios",
                headers=headers,
                json={"name": "Versioned", "starting_cash": "1000"},
            )
            created = client.post(
                "/api/v1/sessions",
                headers=headers,
                json={
                    "portfolio_id": portfolio.json()["id"],
                    "start_date": "2020-01-02",
                    "end_date": "2020-01-06",
                    "instrument_keys": ["key-a"],
                },
            )
            assert created.status_code == 201, created.text
            manifest = tmp_path / "manifest.json"
            manifest.write_bytes(manifest.read_bytes() + b"\n")
            unavailable = client.get(
                f"/api/v1/sessions/{created.json()['id']}",
                headers=headers,
            )
            assert unavailable.status_code == 503
            assert unavailable.json()["error"]["code"] == "simulation_unavailable"
    finally:
        database_engine.dispose()
