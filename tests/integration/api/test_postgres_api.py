from datetime import date
from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete
from sqlalchemy.orm import Session

from stock_market_platform.api.app import create_app
from stock_market_platform.api.config import ApiSettings
from stock_market_platform.api.database import (
    create_database_engine,
    create_session_factory,
)
from stock_market_platform.api.models import Base, User
from tests.infrastructure.availability import require_tcp_service
from tests.infrastructure.config import IntegrationSettings
from tests.unit.simulator.conftest import make_bar, write_gold

pytestmark = pytest.mark.integration


def test_postgres_persists_and_recovers_historical_session(
    integration_settings: IntegrationSettings,
    tmp_path,
) -> None:
    config = integration_settings
    require_tcp_service("PostgreSQL", config.postgres_host, config.postgres_port)
    settings = ApiSettings(
        postgres_host=config.postgres_host,
        postgres_port=config.postgres_port,
        postgres_database=config.postgres_database,
        postgres_user=config.postgres_user,
        postgres_password=config.postgres_password,
        data_lake_root=tmp_path,
    )
    write_gold(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2), open_price="10", close="10"),
            make_bar("key-a", date(2020, 1, 3), open_price="12", close="12"),
            make_bar("key-a", date(2020, 1, 6), open_price="9", close="9"),
        ],
    )
    engine = create_database_engine(settings)
    Base.metadata.create_all(engine)
    factory = create_session_factory(engine)
    email = f"simulation-{uuid4().hex}@example.test"
    try:
        app = create_app(settings, factory)
        with TestClient(app) as client:
            registration = client.post(
                "/api/v1/auth/register",
                json={"email": email, "password": "integration-test-password"},
            )
            assert registration.status_code == 201, registration.text
            token_response = client.post(
                "/api/v1/auth/login",
                json={"email": email, "password": "integration-test-password"},
            )
            assert token_response.status_code == 200, token_response.text
            headers = {
                "Authorization": f"Bearer {token_response.json()['access_token']}"
            }
            portfolio = client.post(
                "/api/v1/portfolios",
                headers=headers,
                json={"name": "PostgreSQL replay", "starting_cash": "1000"},
            )
            assert portfolio.status_code == 201, portfolio.text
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
            session_id = created.json()["id"]
            assert client.post(
                f"/api/v1/sessions/{session_id}/start", headers=headers
            ).status_code == 200
            order = client.post(
                f"/api/v1/sessions/{session_id}/orders",
                headers={**headers, "Idempotency-Key": "pg-order-1"},
                json={
                    "instrument_key": "key-a",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 2,
                },
            )
            assert order.status_code == 201, order.text
            advanced = client.post(
                f"/api/v1/sessions/{session_id}/advance", headers=headers
            )
            assert advanced.status_code == 200, advanced.text
            assert advanced.json()["result"]["executions"][0]["quantity"] == 2

        restarted = create_app(settings, factory)
        with TestClient(restarted) as client:
            recovered = client.get(
                f"/api/v1/sessions/{session_id}", headers=headers
            )
            assert recovered.status_code == 200, recovered.text
            assert recovered.json()["current_date"] == "2020-01-02"
            assert recovered.json()["positions"][0]["quantity"] == 2
            assert Decimal(recovered.json()["latest_snapshot"]["cash"]) == Decimal(
                "980"
            )
    finally:
        with Session(engine) as db:
            db.execute(delete(User).where(User.email == email))
            db.commit()
        engine.dispose()
