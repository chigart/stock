from datetime import datetime
from types import SimpleNamespace

import pytest

from stock_market_platform.dashboard_api import integrations as dashboard_integrations
from stock_market_platform.dashboard_api import raw_events as dashboard_raw_events
from stock_market_platform.dashboard_api.integrations import (
    AirflowClient,
    IntegrationUnavailable,
)
from stock_market_platform.dashboard_api.raw_events import KafkaTestStreamReader
from stock_market_platform.dashboard_api.settings import DashboardSettings
from stock_market_platform.providers.alpaca.raw import (
    RawProviderMessage,
    serialize_raw_message,
)


def test_airflow_client_uses_cached_jwt_bearer_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str]] = []

    def request(url: str, **kwargs: object) -> dict[str, object]:
        if url.endswith("/auth/token"):
            calls.append(("token", ""))
            return {"access_token": "airflow-jwt"}
        calls.append(("api", str(kwargs.get("bearer_token", ""))))
        return {"scheduler": {"status": "healthy"}}

    monkeypatch.setattr(dashboard_integrations, "_request_json", request)
    client = AirflowClient(
        DashboardSettings(
            airflow_username="dashboard",
            airflow_password="local-secret",
        )
    )

    client.health()
    client.health()

    assert calls == [("token", ""), ("api", "airflow-jwt"), ("api", "airflow-jwt")]


def test_airflow_client_refreshes_expired_token_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token_number = 0
    api_calls = 0

    def request(url: str, **kwargs: object) -> dict[str, object]:
        nonlocal token_number, api_calls
        if url.endswith("/auth/token"):
            token_number += 1
            return {"access_token": f"token-{token_number}"}
        api_calls += 1
        if api_calls == 1:
            raise IntegrationUnavailable("unauthorized", status_code=401)
        assert kwargs["bearer_token"] == "token-2"
        return {"scheduler": {"status": "healthy"}}

    monkeypatch.setattr(dashboard_integrations, "_request_json", request)
    client = AirflowClient(
        DashboardSettings(
            airflow_username="dashboard",
            airflow_password="local-secret",
        )
    )

    assert client.health()["scheduler"] == {"status": "healthy"}
    assert token_number == 2
    assert api_calls == 2


def test_airflow_stop_fails_active_tasks_before_the_dag_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str, dict[str, object] | None]] = []
    client = AirflowClient(DashboardSettings())

    def request(
        path: str,
        *,
        method: str = "GET",
        body: dict[str, object] | None = None,
    ) -> dict[str, object]:
        calls.append((path, method, body))
        if path.endswith("/taskInstances?limit=100"):
            return {
                "task_instances": [
                    {"task_id": "ingest_alpaca", "state": "running"},
                    {"task_id": "initialize_topics", "state": "success"},
                ]
            }
        return {"state": "failed"}

    monkeypatch.setattr(client, "_request", request)

    result = client.stop("market_streaming_pipeline", "run-1")

    assert result == {"state": "failed"}
    assert calls == [
        (
            "dags/market_streaming_pipeline/dagRuns/run-1/taskInstances?limit=100",
            "GET",
            None,
        ),
        (
            "dags/market_streaming_pipeline/dagRuns/run-1/taskInstances/ingest_alpaca",
            "PATCH",
            {"new_state": "failed"},
        ),
        (
            "dags/market_streaming_pipeline/dagRuns/run-1",
            "PATCH",
            {"state": "failed"},
        ),
    ]


def test_airflow_trigger_includes_aware_logical_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str, dict[str, object] | None]] = []
    client = AirflowClient(DashboardSettings())

    def request(
        path: str,
        *,
        method: str = "GET",
        body: dict[str, object] | None = None,
    ) -> dict[str, object]:
        calls.append((path, method, body))
        if method == "PATCH":
            return {"is_paused": False}
        return {"dag_run_id": "dashboard__test", "state": "queued"}

    monkeypatch.setattr(client, "_request", request)

    result = client.trigger(
        "market_streaming_pipeline",
        {"stream_mode": "test", "symbols": ["FAKEPACA"]},
    )

    assert calls[0] == (
        "dags/market_streaming_pipeline",
        "PATCH",
        {"is_paused": False},
    )
    assert calls[1][0] == "dags/market_streaming_pipeline/dagRuns"
    assert calls[1][1] == "POST"
    body = calls[1][2]
    assert isinstance(body, dict)
    logical_date = body["logical_date"]
    assert isinstance(logical_date, str)
    assert datetime.fromisoformat(logical_date).utcoffset() is not None
    assert body["conf"] == {"stream_mode": "test", "symbols": ["FAKEPACA"]}
    assert result["state"] == "queued"


def test_raw_kafka_reader_returns_only_test_messages_without_committing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    received_at = "2026-12-10T01:00:00Z"

    def raw_record(stream_mode: str, symbol: str) -> bytes:
        return serialize_raw_message(
            RawProviderMessage.model_validate(
                {
                    "provider": "alpaca",
                    "feed": "iex",
                    "stream_mode": stream_mode,
                    "message_type": "trade",
                    "symbol": symbol,
                    "provider_event_time": received_at,
                    "received_at": received_at,
                    "payload": {},
                }
            )
        )

    messages = [
        SimpleNamespace(error=lambda: None, value=lambda: raw_record("live", "AAPL")),
        SimpleNamespace(
            error=lambda: None,
            value=lambda: raw_record("test", "FAKEPACA"),
        ),
    ]
    committed: list[bool] = []

    class FakeConsumer:
        def __init__(self, _configuration: dict[str, object]) -> None:
            pass

        def list_topics(self, _topic: str, *, timeout: float) -> SimpleNamespace:
            assert timeout == 0.1
            return SimpleNamespace(
                topics={
                    "market.raw.alpaca": SimpleNamespace(
                        error=None,
                        partitions={0: object()},
                    )
                }
            )

        def get_watermark_offsets(
            self, _partition: object, *, timeout: float
        ) -> tuple[int, int]:
            assert timeout == 0.1
            return (0, len(messages))

        def assign(self, _partitions: list[object]) -> None:
            return None

        def poll(self, _timeout: float) -> object | None:
            return messages.pop(0) if messages else None

        def close(self) -> None:
            return None

        def commit(self) -> None:
            committed.append(True)

    monkeypatch.setattr(dashboard_raw_events, "Consumer", FakeConsumer)
    reader = KafkaTestStreamReader(
        DashboardSettings(
            kafka_bootstrap_servers="localhost:9092",
            request_timeout_seconds=0.1,
        )
    )

    events = reader.recent_test_events()

    assert len(events) == 1
    assert events[0]["symbol"] == "FAKEPACA"
    assert events[0]["stream_mode"] == "test"
    assert events[0]["raw_only"] is True
    assert committed == []
