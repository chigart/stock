"""Dashboard integration composition and safe Airflow operations."""

import logging
from collections.abc import Callable

from fastapi import HTTPException, status

from stock_market_platform.dashboard_api.integrations import (
    AirflowClient,
    AlpacaClock,
    ClickHouseReadClient,
    IntegrationUnavailable,
    PrometheusClient,
)
from stock_market_platform.dashboard_api.models import StreamStartRequest
from stock_market_platform.dashboard_api.raw_events import KafkaTestStreamReader
from stock_market_platform.dashboard_api.settings import DashboardSettings

logger = logging.getLogger(__name__)
ALLOWED_DAG_IDS = frozenset(
    {"historical_batch_pipeline", "market_streaming_pipeline"}
)
MARKET_STREAMING_DAG_ID = "market_streaming_pipeline"


class DashboardIntegrations:
    def __init__(self, settings: DashboardSettings) -> None:
        self.prometheus = PrometheusClient(settings)
        self.airflow = AirflowClient(settings)
        self.clickhouse = ClickHouseReadClient(settings)
        self.alpaca_clock = AlpacaClock(settings)
        self.kafka_test_stream = KafkaTestStreamReader(settings)
        self.settings = settings


def integration_result(operation: Callable[[], object]) -> dict[str, object]:
    try:
        return {"status": "available", "data": operation()}
    except IntegrationUnavailable as error:
        logger.warning("Dashboard integration unavailable: %s", error)
        return {"status": "unavailable", "error": str(error)}


def trigger_dag(
    integrations: DashboardIntegrations,
    dag_id: str,
    request: StreamStartRequest,
) -> dict[str, object]:
    if dag_id not in ALLOWED_DAG_IDS:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "unsupported_dag", "message": "DAG is not allowlisted"},
        )
    if dag_id != MARKET_STREAMING_DAG_ID and (
        request.stream_mode != "live"
        or request.symbols is not None
        or request.channels is not None
    ):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": "unsupported_dag_parameters",
                "message": "Only the market streaming DAG accepts stream settings",
            },
        )
    conf: dict[str, object] = {}
    if dag_id == MARKET_STREAMING_DAG_ID:
        conf["stream_mode"] = request.stream_mode
        if request.symbols is not None:
            conf["symbols"] = list(request.symbols)
        if request.channels is not None:
            conf["channels"] = list(request.channels)
    try:
        return integrations.airflow.trigger(dag_id, conf)
    except IntegrationUnavailable as error:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"code": "airflow_unavailable", "message": str(error)},
        ) from error


def job_status(
    prometheus_result: dict[str, object],
    target_jobs: dict[str, object],
    job_name: str,
) -> dict[str, object]:
    if prometheus_result.get("status") != "available":
        return {
            "status": "unavailable",
            "error": prometheus_result.get("error", "Prometheus is unavailable"),
        }
    alternatives = {
        "ingestion": ("ingestion", "airflow-ingestion"),
        "spark-streaming": ("spark-streaming", "airflow-spark-streaming"),
    }.get(job_name, (job_name,))
    available = any(
        target_jobs.get(name) == "1" or target_jobs.get(name) == 1
        for name in alternatives
    )
    configured = any(name in target_jobs for name in alternatives)
    value = "1" if available else "0" if configured else None
    return {
        "status": "available" if value is not None else "not_configured",
        "up": value,
    }
