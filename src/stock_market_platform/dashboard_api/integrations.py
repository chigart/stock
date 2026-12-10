"""Bounded read-only integrations for the dashboard API."""

import base64
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

import clickhouse_connect
from alpaca.common.exceptions import APIError
from clickhouse_connect.driver.exceptions import ClickHouseError
from requests.exceptions import RequestException

from stock_market_platform.dashboard_api.settings import DashboardSettings

logger = logging.getLogger(__name__)


class IntegrationUnavailable(RuntimeError):
    """Raised when an external local integration cannot serve a request."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def _request_json(
    url: str,
    *,
    timeout: float,
    method: str = "GET",
    body: dict[str, object] | None = None,
    username: str = "",
    password: str = "",
    bearer_token: str = "",
) -> dict[str, Any]:
    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body, separators=(",", ":")).encode("utf-8")
    if username and password:
        credentials = base64.b64encode(
            f"{username}:{password}".encode("utf-8")
        ).decode("ascii")
        headers["Authorization"] = f"Basic {credentials}"
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"
    request = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            response_body = response.read()
            payload = json.loads(response_body) if response_body else {}
    except HTTPError as error:
        raise IntegrationUnavailable(
            f"Service returned HTTP {error.code}",
            status_code=error.code,
        ) from error
    except (URLError, TimeoutError, json.JSONDecodeError, UnicodeDecodeError) as error:
        raise IntegrationUnavailable("Service request failed") from error
    if not isinstance(payload, dict):
        raise IntegrationUnavailable("Service returned an invalid response")
    return payload


class PrometheusClient:
    def __init__(self, settings: DashboardSettings) -> None:
        self._settings = settings

    def query(self, expression: str) -> list[dict[str, object]]:
        url = (
            f"{self._settings.prometheus_url}/api/v1/query?"
            f"{urlencode({'query': expression})}"
        )
        response = _request_json(url, timeout=self._settings.request_timeout_seconds)
        if response.get("status") != "success":
            raise IntegrationUnavailable("Prometheus query was not successful")
        data = response.get("data")
        results = data.get("result") if isinstance(data, dict) else None
        if not isinstance(results, list):
            raise IntegrationUnavailable("Prometheus returned invalid query data")
        metrics: list[dict[str, object]] = []
        for result in results:
            if not isinstance(result, dict):
                continue
            labels = result.get("metric")
            value = result.get("value")
            if not isinstance(labels, dict) or not isinstance(value, list):
                continue
            metrics.append(
                {
                    "labels": labels,
                    "value": value[1] if len(value) > 1 else None,
                    "timestamp": value[0] if value else None,
                }
            )
        return metrics


class AirflowClient:
    def __init__(self, settings: DashboardSettings) -> None:
        self._settings = settings
        self._token: str | None = None
        self._token_expires_at = 0.0

    def _get_token(self) -> str:
        if self._token and time.monotonic() < self._token_expires_at:
            return self._token
        if not self._settings.airflow_username or not self._settings.airflow_password:
            raise IntegrationUnavailable("Airflow API credentials are not configured")
        response = _request_json(
            f"{self._settings.airflow_url}/auth/token",
            timeout=self._settings.request_timeout_seconds,
            method="POST",
            body={
                "username": self._settings.airflow_username,
                "password": self._settings.airflow_password,
            },
        )
        token = response.get("access_token")
        if not isinstance(token, str) or not token:
            raise IntegrationUnavailable("Airflow did not return an API token")
        self._token = token
        self._token_expires_at = time.monotonic() + 240
        return token

    def _request(
        self,
        path: str,
        *,
        method: str = "GET",
        body: dict[str, object] | None = None,
    ) -> dict[str, Any]:
        url = f"{self._settings.airflow_url}/api/v2/{path.lstrip('/')}"
        for attempt in range(2):
            token = self._get_token()
            try:
                return _request_json(
                    url,
                    timeout=self._settings.request_timeout_seconds,
                    method=method,
                    body=body,
                    bearer_token=token,
                )
            except IntegrationUnavailable as error:
                if error.status_code != 401 or attempt == 1:
                    raise
                self._token = None
                self._token_expires_at = 0
        raise IntegrationUnavailable("Airflow API request failed")

    def health(self) -> dict[str, object]:
        return self._request("monitor/health")

    def dags(self) -> list[dict[str, object]]:
        response = self._request("dags?limit=100")
        dags = response.get("dags")
        if not isinstance(dags, list):
            raise IntegrationUnavailable("Airflow returned invalid DAG data")
        return [dag for dag in dags if isinstance(dag, dict)]

    def runs(self, dag_id: str, *, limit: int = 20) -> list[dict[str, object]]:
        path = (
            f"dags/{quote(dag_id, safe='')}/dagRuns?"
            f"{urlencode({'limit': limit, 'order_by': '-logical_date'})}"
        )
        response = self._request(path)
        runs = response.get("dag_runs")
        if not isinstance(runs, list):
            raise IntegrationUnavailable("Airflow returned invalid DAG run data")
        return [run for run in runs if isinstance(run, dict)]

    def task_instances(
        self, dag_id: str, run_id: str, *, limit: int = 100
    ) -> list[dict[str, object]]:
        path = (
            f"dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}"
            f"/taskInstances?{urlencode({'limit': limit})}"
        )
        response = self._request(path)
        task_instances = response.get("task_instances")
        if not isinstance(task_instances, list):
            raise IntegrationUnavailable("Airflow returned invalid task data")
        return [task for task in task_instances if isinstance(task, dict)]

    def trigger(self, dag_id: str, conf: dict[str, object]) -> dict[str, object]:
        self._request(
            f"dags/{quote(dag_id, safe='')}",
            method="PATCH",
            body={"is_paused": False},
        )
        return self._request(
            f"dags/{quote(dag_id, safe='')}/dagRuns",
            method="POST",
            body={
                "dag_run_id": f"dashboard__{uuid4().hex}",
                "logical_date": datetime.now(timezone.utc).isoformat(),
                "conf": conf,
            },
        )

    def stop(self, dag_id: str, run_id: str) -> dict[str, object]:
        for task in self.task_instances(dag_id, run_id, limit=100):
            if task.get("state") not in {"queued", "running"}:
                continue
            task_id = task.get("task_id")
            if not isinstance(task_id, str) or not task_id:
                raise IntegrationUnavailable(
                    "Airflow returned invalid active task instance data"
                )
            path = (
                f"dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}"
                f"/taskInstances/{quote(task_id, safe='')}"
            )
            self._request(path, method="PATCH", body={"new_state": "failed"})
        return self._request(
            f"dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}",
            method="PATCH",
            body={"state": "failed"},
        )


class ClickHouseReadClient:
    def __init__(self, settings: DashboardSettings) -> None:
        self._settings = settings

    def _client(self):
        if not self._settings.clickhouse_password:
            raise IntegrationUnavailable(
                "Read-only ClickHouse credentials are not configured"
            )
        try:
            return clickhouse_connect.get_client(
                host=self._settings.clickhouse_host,
                port=self._settings.clickhouse_http_port,
                username=self._settings.clickhouse_username,
                password=self._settings.clickhouse_password,
                database=self._settings.clickhouse_database,
                connect_timeout=self._settings.request_timeout_seconds,
                send_receive_timeout=self._settings.request_timeout_seconds,
            )
        except (ClickHouseError, OSError, TimeoutError) as error:
            logger.warning("Could not connect to ClickHouse", exc_info=error)
            raise IntegrationUnavailable("ClickHouse connection failed") from error

    def health(self) -> bool:
        client = self._client()
        try:
            client.query("SELECT 1")
            return True
        except (ClickHouseError, OSError, TimeoutError) as error:
            logger.warning("ClickHouse health query failed", exc_info=error)
            raise IntegrationUnavailable("ClickHouse query failed") from error
        finally:
            client.close()

    def summary(self, *, since_minutes: int = 60) -> list[dict[str, object]]:
        database = self._settings.clickhouse_database
        client = self._client()
        summaries: list[dict[str, object]] = []
        queries = {
            "trade": (
                "market_trades",
                "event_time",
                "avg(price)",
            ),
            "quote": (
                "market_quotes",
                "event_time",
                "avg((bid_price + ask_price) / 2)",
            ),
            "bar": (
                "market_bars",
                "window_start",
                "avg(close)",
            ),
        }
        try:
            for kind, (table, time_column, average_expression) in queries.items():
                result = client.query(
                    f"""
                    SELECT
                        count() AS record_count,
                        toString(max({time_column})) AS latest_event_time,
                        toString({average_expression}) AS average_value
                    FROM `{database}`.{table}
                    WHERE {time_column} >= now() - toIntervalMinute({{minutes:Int32}})
                    """,
                    parameters={"minutes": since_minutes},
                )
                row = result.result_set[0]
                summaries.append(
                    {
                        "event_type": kind,
                        "record_count": row[0],
                        "latest_event_time": row[1],
                        "average_value": row[2],
                    }
                )
        except (ClickHouseError, OSError, TimeoutError) as error:
            logger.warning("ClickHouse market summary query failed", exc_info=error)
            raise IntegrationUnavailable("ClickHouse market summary query failed") from error
        finally:
            client.close()
        return summaries

    def recent_events(
        self,
        *,
        symbol: str | None,
        event_type: str | None,
        since_minutes: int,
        limit: int,
    ) -> list[dict[str, object]]:
        database = self._settings.clickhouse_database
        if not self._settings.clickhouse_password:
            raise IntegrationUnavailable(
                "Read-only ClickHouse credentials are not configured"
            )
        tables = {
            "trade": (
                "market_trades",
                "event_time",
                "price, quantity, NULL AS bid_price, NULL AS ask_price, "
                "NULL AS bid_size, NULL AS ask_size, "
                "NULL AS open, NULL AS high, NULL AS low, NULL AS close, "
                "NULL AS volume",
            ),
            "quote": (
                "market_quotes",
                "event_time",
                "NULL AS price, NULL AS quantity, bid_price, ask_price, "
                "bid_size, ask_size, "
                "NULL AS open, NULL AS high, NULL AS low, NULL AS close, "
                "NULL AS volume",
            ),
            "bar": (
                "market_bars",
                "window_start",
                "NULL AS price, NULL AS quantity, NULL AS bid_price, "
                "NULL AS ask_price, NULL AS bid_size, NULL AS ask_size, "
                "open, high, low, close, volume",
            ),
        }
        selected_types = (
            [event_type] if event_type is not None else list(tables.keys())
        )
        client = self._client()
        events: list[dict[str, object]] = []
        try:
            for kind in selected_types:
                table, time_column, values = tables[kind]
                query = f"""
                    SELECT
                        toString({time_column}) AS event_time_string,
                        symbol,
                        '{kind}' AS event_type,
                        {values}
                    FROM `{database}`.{table}
                    WHERE {time_column} >= now() - toIntervalMinute({{minutes:Int32}})
                      AND ({{symbol:String}} = '' OR symbol = {{symbol:String}})
                    ORDER BY {time_column} DESC
                    LIMIT {{limit:UInt32}}
                """
                result = client.query(
                    query,
                    parameters={
                        "minutes": since_minutes,
                        "symbol": symbol or "",
                        "limit": limit,
                    },
                )
                columns: tuple[str, ...] = (
                    "event_time_string",
                    "symbol",
                    "event_type",
                    "price",
                    "quantity",
                    "bid_price",
                    "ask_price",
                    "bid_size",
                    "ask_size",
                    "open",
                    "high",
                    "low",
                    "close",
                    "volume",
                )
                for row in result.result_set:
                    event: dict[str, object] = {
                        str(column): value
                        for column, value in zip(columns, row, strict=True)
                    }
                    event["event_time"] = event.pop("event_time_string")
                    events.append(event)
        except IntegrationUnavailable:
            raise
        except (ClickHouseError, OSError, TimeoutError) as error:
            logger.warning("ClickHouse market-data query failed", exc_info=error)
            raise IntegrationUnavailable("ClickHouse market-data query failed") from error
        finally:
            client.close()

        events.sort(key=lambda event: str(event["event_time"]), reverse=True)
        return events[:limit]


class AlpacaClock:
    def __init__(self, settings: DashboardSettings) -> None:
        self._settings = settings

    def status(self) -> dict[str, object]:
        if not self._settings.alpaca_api_key or not self._settings.alpaca_secret_key:
            raise IntegrationUnavailable("Alpaca credentials are not configured")
        try:
            from alpaca.trading.client import TradingClient
            from alpaca.trading.models import Clock

            clock = TradingClient(
                self._settings.alpaca_api_key,
                self._settings.alpaca_secret_key,
                paper=True,
            ).get_clock()
        except (APIError, RequestException, OSError, TimeoutError) as error:
            logger.warning("Alpaca market clock request failed", exc_info=error)
            raise IntegrationUnavailable("Alpaca market clock is unavailable") from error
        if not isinstance(clock, Clock):
            raise IntegrationUnavailable("Alpaca returned an invalid market clock")
        return {
            "is_open": bool(clock.is_open),
            "timestamp": _iso_value(clock.timestamp),
            "next_open": _iso_value(clock.next_open),
            "next_close": _iso_value(clock.next_close),
        }


def _iso_value(value: object) -> str | None:
    if isinstance(value, datetime):
        timestamp = value.astimezone(timezone.utc)
        return timestamp.isoformat().replace("+00:00", "Z")
    return None
