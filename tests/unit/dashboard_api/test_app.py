from types import SimpleNamespace
from typing import cast

import pytest
from fastapi.testclient import TestClient

from stock_market_platform.dashboard_api.app import DashboardIntegrations, create_app
from stock_market_platform.dashboard_api.integrations import (
    ClickHouseReadClient,
    IntegrationUnavailable,
)
from stock_market_platform.dashboard_api.settings import DashboardSettings


class FakeAirflow:
    def __init__(self) -> None:
        self.triggered: list[tuple[str, dict[str, object]]] = []
        self.stopped: list[tuple[str, str]] = []
        self.run_state = "running"

    def health(self) -> dict[str, object]:
        return {"scheduler": {"status": "healthy"}}

    def dags(self) -> list[dict[str, object]]:
        return [{"dag_id": "market_streaming_pipeline"}]

    def runs(self, dag_id: str, *, limit: int = 20) -> list[dict[str, object]]:
        del limit
        return (
            [{"dag_run_id": "run-1", "state": self.run_state, "conf": {}}]
            if dag_id == "market_streaming_pipeline"
            else []
        )

    def task_instances(
        self, dag_id: str, run_id: str, *, limit: int = 100
    ) -> list[dict[str, object]]:
        del dag_id, run_id, limit
        return [{"task_id": "ingest_alpaca", "state": "running"}]

    def trigger(self, dag_id: str, conf: dict[str, object]) -> dict[str, object]:
        self.triggered.append((dag_id, conf))
        return {"dag_run_id": "run-new", "state": "queued"}

    def stop(self, dag_id: str, run_id: str) -> dict[str, object]:
        self.stopped.append((dag_id, run_id))
        return {"dag_run_id": run_id, "state": "failed"}


class FakeIntegrations:
    def __init__(self) -> None:
        self.settings = DashboardSettings()
        self.prometheus = SimpleNamespace(query=lambda _expression: [])
        self.airflow = FakeAirflow()
        self.market_queries: list[dict[str, object]] = []
        self.clickhouse = SimpleNamespace(
            health=lambda: True,
            summary=lambda **_kwargs: [],
            recent_events=lambda **kwargs: self.market_queries.append(kwargs) or [],
        )
        self.alpaca_clock = SimpleNamespace(
            status=lambda: {"is_open": False, "next_open": "2026-12-10T14:30:00Z"}
        )
        self.kafka_test_stream = SimpleNamespace(recent_test_events=lambda: [])


@pytest.fixture
def integrations() -> FakeIntegrations:
    return FakeIntegrations()


@pytest.fixture
def client(integrations: FakeIntegrations) -> TestClient:
    return TestClient(
        create_app(
            DashboardSettings(),
            integrations=cast(DashboardIntegrations, integrations),
        )
    )


def test_test_stream_trigger_is_explicitly_faked_and_allowlisted(
    client: TestClient,
    integrations: FakeIntegrations,
) -> None:
    response = client.post(
        "/api/v1/operations/streaming/start",
        json={"stream_mode": "test", "symbols": ["FAKEPACA"]},
    )

    assert response.status_code == 200
    assert integrations.airflow.triggered == [
        ("market_streaming_pipeline", {"stream_mode": "test", "symbols": ["FAKEPACA"]})
    ]


def test_live_stream_is_allowed_when_market_is_closed(
    client: TestClient,
    integrations: FakeIntegrations,
) -> None:
    response = client.post(
        "/api/v1/operations/streaming/start",
        json={"stream_mode": "live", "symbols": ["AAPL"]},
    )

    assert response.status_code == 200
    assert integrations.alpaca_clock.status()["is_open"] is False
    assert integrations.airflow.triggered == [
        ("market_streaming_pipeline", {"stream_mode": "live", "symbols": ["AAPL"]})
    ]


def test_test_mode_rejects_live_symbols_and_unlisted_dags(
    client: TestClient,
    integrations: FakeIntegrations,
) -> None:
    invalid_mode = client.post(
        "/api/v1/operations/streaming/start",
        json={"stream_mode": "test", "symbols": ["AAPL"]},
    )
    unlisted_dag = client.post(
        "/api/v1/airflow/dags/unrestricted_shell/runs",
        json={},
    )

    assert invalid_mode.status_code == 422
    assert unlisted_dag.status_code == 404
    assert integrations.airflow.triggered == []


def test_stop_only_updates_an_active_allowlisted_streaming_run(
    client: TestClient,
    integrations: FakeIntegrations,
) -> None:
    stopped = client.post("/api/v1/operations/streaming/run-1/stop")
    integrations.airflow.run_state = "success"
    completed = client.post("/api/v1/operations/streaming/run-1/stop")

    assert stopped.status_code == 200
    assert integrations.airflow.stopped == [("market_streaming_pipeline", "run-1")]
    assert completed.status_code == 409
    assert integrations.airflow.stopped == [("market_streaming_pipeline", "run-1")]


def test_overview_surfaces_unavailable_integrations(
    client: TestClient,
    integrations: FakeIntegrations,
) -> None:
    def clickhouse_offline() -> bool:
        raise IntegrationUnavailable("ClickHouse is offline")

    integrations.clickhouse.health = clickhouse_offline

    response = client.get("/api/v1/overview")

    assert response.status_code == 200
    assert response.json()["integrations"]["clickhouse"] == {
        "status": "unavailable",
        "error": "ClickHouse is offline",
    }


def test_market_data_rejects_invalid_symbol_before_query(
    client: TestClient,
    integrations: FakeIntegrations,
) -> None:
    response = client.get("/api/v1/market/events?symbol=AAPL%3BSELECT")

    assert response.status_code == 422
    assert integrations.market_queries == []


def test_dashboard_api_rejects_non_local_host(client: TestClient) -> None:
    response = client.get("/health/live", headers={"host": "dashboard.example"})

    assert response.status_code == 400


def test_clickhouse_adapter_uses_only_bounded_select_queries(monkeypatch: pytest.MonkeyPatch) -> None:
    class ReadOnlyConnection:
        queries: list[str] = []

        def query(self, query: str, parameters: dict[str, object]) -> SimpleNamespace:
            self.queries.append(query)
            assert parameters["limit"] == 10
            return SimpleNamespace(result_set=[])

        def close(self) -> None:
            return None

    connection = ReadOnlyConnection()
    monkeypatch.setattr(
        "stock_market_platform.dashboard_api.integrations.clickhouse_connect.get_client",
        lambda **_kwargs: connection,
    )
    reader = ClickHouseReadClient(
        DashboardSettings(clickhouse_password="read-only-secret")
    )

    reader.recent_events(
        symbol="AAPL",
        event_type="trade",
        since_minutes=30,
        limit=10,
    )

    assert len(connection.queries) == 1
    assert connection.queries[0].lstrip().startswith("SELECT")


def test_clickhouse_recent_events_does_not_shadow_timestamp_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ReadOnlyConnection:
        def query(
            self, query: str, parameters: dict[str, object]
        ) -> SimpleNamespace:
            assert "toString(event_time) AS event_time_string" in query
            assert "WHERE event_time >= now()" in query
            assert parameters["limit"] == 10
            return SimpleNamespace(
                result_set=[
                    (
                        "2026-12-10 01:00:00.000000",
                        "AAPL",
                        "trade",
                        "123.45",
                        "10",
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                ]
            )

        def close(self) -> None:
            return None

    connection = ReadOnlyConnection()
    monkeypatch.setattr(
        "stock_market_platform.dashboard_api.integrations.clickhouse_connect.get_client",
        lambda **_kwargs: connection,
    )
    reader = ClickHouseReadClient(
        DashboardSettings(clickhouse_password="read-only-secret")
    )

    events = reader.recent_events(
        symbol="AAPL",
        event_type="trade",
        since_minutes=30,
        limit=10,
    )

    assert events[0]["event_time"] == "2026-12-10 01:00:00.000000"
    assert events[0]["symbol"] == "AAPL"
    assert "event_time_string" not in events[0]
