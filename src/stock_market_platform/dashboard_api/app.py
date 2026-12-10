"""FastAPI application for the local data-engineering dashboard."""

import logging
import re
from datetime import UTC, datetime
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse

from stock_market_platform.dashboard_api.integrations import IntegrationUnavailable
from stock_market_platform.dashboard_api.models import StreamStartRequest
from stock_market_platform.dashboard_api.services import (
    ALLOWED_DAG_IDS,
    MARKET_STREAMING_DAG_ID,
    DashboardIntegrations,
    integration_result,
    job_status,
)
from stock_market_platform.dashboard_api.services import (
    trigger_dag as trigger_airflow_dag,
)
from stock_market_platform.dashboard_api.settings import (
    DashboardSettings,
    load_dashboard_settings,
)

logger = logging.getLogger(__name__)
_SYMBOL_PATTERN = re.compile(r"^[A-Z0-9][A-Z0-9.-]*$")

def create_app(
    settings: DashboardSettings | None = None,
    integrations: DashboardIntegrations | None = None,
) -> FastAPI:
    configured = settings or load_dashboard_settings()
    application = FastAPI(
        title="Local Data Engineering Dashboard API",
        version="1.0.0",
        description="Local-only read-only observability and allowlisted controls.",
    )
    application.add_middleware(
        TrustedHostMiddleware,
        allowed_hosts=["localhost", "127.0.0.1", "dashboard-api", "testserver"],
    )
    application.state.integrations = integrations or DashboardIntegrations(configured)

    @application.exception_handler(RequestValidationError)
    async def validation_error_handler(
        _request, error: RequestValidationError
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
    def readiness() -> dict[str, str]:
        return {"status": "ready"}

    @application.get("/api/v1/overview", tags=["overview"])
    def overview() -> dict[str, object]:
        current = application.state.integrations
        prometheus_data = integration_result(lambda: current.prometheus.query("up"))
        airflow_data = integration_result(current.airflow.health)
        clickhouse_data = integration_result(current.clickhouse.health)
        market_summary = integration_result(
            lambda: current.clickhouse.summary(since_minutes=60)
        )
        clock_data = integration_result(current.alpaca_clock.status)
        prometheus_targets = prometheus_data.get("data")
        target_jobs: dict[str, object] = {}
        if isinstance(prometheus_targets, list):
            for target in prometheus_targets:
                if not isinstance(target, dict):
                    continue
                labels = target.get("labels")
                if isinstance(labels, dict) and isinstance(labels.get("job"), str):
                    target_jobs[labels["job"]] = target.get("value")
        resource_expressions = {
            "cpu_percent": '(1 - avg(rate(node_cpu_seconds_total{mode="idle"}[5m]))) * 100',
            "memory_percent": (
                "(1 - node_memory_MemAvailable_bytes / "
                "node_memory_MemTotal_bytes) * 100"
            ),
            "disk_percent": (
                '(1 - node_filesystem_avail_bytes{mountpoint="/"} / '
                'node_filesystem_size_bytes{mountpoint="/"}) * 100'
            ),
            "docker_running_containers": "sum(stock_container_running)",
            "kafka_consumer_lag": (
                "sum by (topic, consumergroup) (kafka_consumergroup_lag)"
            ),
            "kafka_topic_messages": (
                "sum by (topic) (kafka_topic_partition_current_offset - "
                "kafka_topic_partition_oldest_offset)"
            ),
            "kafka_messages_per_second": (
                "sum by (topic) (rate(kafka_topic_partition_current_offset[5m]))"
            ),
        }
        combined_resource_query = " or ".join(
            "label_replace("
            f"({expression}), \"dashboard_metric\", \"{name}\", \"\", \"\")"
            for name, expression in resource_expressions.items()
        )
        resource_result = integration_result(
            lambda: current.prometheus.query(combined_resource_query)
        )
        resource_data = resource_result.get("data")
        resources: dict[str, dict[str, object]] = {}
        for name in resource_expressions:
            matches = []
            if isinstance(resource_data, list):
                matches = [
                    metric
                    for metric in resource_data
                    if isinstance(metric, dict)
                    and isinstance(metric.get("labels"), dict)
                    and metric["labels"].get("dashboard_metric") == name
                ]
            resources[name] = (
                {"status": "available", "data": matches}
                if resource_result.get("status") == "available"
                else {
                    "status": "unavailable",
                    "error": resource_result.get("error", "Prometheus unavailable"),
                }
            )
        return {
            "generated_at": datetime.now(UTC).isoformat(),
            "integrations": {
                "prometheus": prometheus_data,
                "airflow": airflow_data,
                "clickhouse": clickhouse_data,
                "ingestion": job_status(prometheus_data, target_jobs, "ingestion"),
                "kafka": job_status(prometheus_data, target_jobs, "kafka"),
                "spark": job_status(prometheus_data, target_jobs, "spark-streaming"),
                "postgres": job_status(prometheus_data, target_jobs, "postgresql"),
                "docker_health": job_status(
                    prometheus_data, target_jobs, "docker-health"
                ),
                "host": job_status(prometheus_data, target_jobs, "host"),
                "market_clock": clock_data,
            },
            "market_summary": market_summary,
            "targets": target_jobs,
            "resources": resources,
        }

    @application.get("/api/v1/airflow/dags", tags=["airflow"])
    def list_dags() -> dict[str, object]:
        try:
            return {"dags": application.state.integrations.airflow.dags()}
        except IntegrationUnavailable as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"code": "airflow_unavailable", "message": str(error)},
            ) from error

    @application.get("/api/v1/airflow/dags/{dag_id}/runs", tags=["airflow"])
    def list_dag_runs(
        dag_id: str,
        limit: int = Query(default=20, ge=1, le=100),
    ) -> dict[str, object]:
        if dag_id not in ALLOWED_DAG_IDS:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={
                    "code": "unsupported_dag",
                    "message": "DAG is not allowlisted",
                },
            )
        try:
            return {
                "dag_id": dag_id,
                "runs": application.state.integrations.airflow.runs(
                    dag_id, limit=limit
                ),
            }
        except IntegrationUnavailable as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"code": "airflow_unavailable", "message": str(error)},
            ) from error

    @application.get(
        "/api/v1/airflow/dags/{dag_id}/runs/{run_id}/tasks",
        tags=["airflow"],
    )
    def list_task_instances(dag_id: str, run_id: str) -> dict[str, object]:
        if dag_id not in ALLOWED_DAG_IDS:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={
                    "code": "unsupported_dag",
                    "message": "DAG is not allowlisted",
                },
            )
        try:
            tasks = application.state.integrations.airflow.task_instances(
                dag_id, run_id
            )
        except IntegrationUnavailable as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"code": "airflow_unavailable", "message": str(error)},
            ) from error
        return {"dag_id": dag_id, "run_id": run_id, "tasks": tasks}

    @application.post("/api/v1/airflow/dags/{dag_id}/runs", tags=["operations"])
    def trigger_dag(
        dag_id: str,
        request: StreamStartRequest = StreamStartRequest(),
    ) -> dict[str, object]:
        return trigger_airflow_dag(application.state.integrations, dag_id, request)

    @application.post("/api/v1/operations/streaming/start", tags=["operations"])
    def start_streaming(
        request: StreamStartRequest = StreamStartRequest(),
    ) -> dict[str, object]:
        return trigger_airflow_dag(
            application.state.integrations,
            MARKET_STREAMING_DAG_ID,
            request,
        )

    @application.post(
        "/api/v1/operations/streaming/{run_id}/stop",
        tags=["operations"],
    )
    def stop_streaming(run_id: str) -> dict[str, object]:
        airflow = application.state.integrations.airflow
        try:
            runs = airflow.runs(MARKET_STREAMING_DAG_ID, limit=100)
            run = next(
                (
                    item
                    for item in runs
                    if item.get("dag_run_id", item.get("run_id")) == run_id
                ),
                None,
            )
            if run is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail={"code": "run_not_found", "message": "DAG run not found"},
                )
            if run.get("state") not in {"queued", "running"}:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail={
                        "code": "run_not_active",
                        "message": "Only queued or running DAG runs can be stopped",
                    },
                )
            result = airflow.stop(MARKET_STREAMING_DAG_ID, run_id)
        except IntegrationUnavailable as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"code": "airflow_unavailable", "message": str(error)},
            ) from error
        return {"dag_id": MARKET_STREAMING_DAG_ID, "run": result}

    @application.get("/api/v1/market/events", tags=["market-data"])
    def market_events(
        symbol: str | None = None,
        event_type: Literal["trade", "quote", "bar"] | None = None,
        since_minutes: int = Query(default=60, ge=1, le=1440),
        limit: int | None = Query(default=None, ge=1, le=500),
    ) -> dict[str, object]:
        normalized_symbol = symbol.strip().upper() if symbol else None
        if normalized_symbol and not _SYMBOL_PATTERN.fullmatch(normalized_symbol):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={"code": "invalid_symbol", "message": "Invalid symbol"},
            )
        current = application.state.integrations
        bounded_limit = min(
            limit or current.settings.max_market_events,
            current.settings.max_market_events,
        )
        try:
            events = current.clickhouse.recent_events(
                symbol=normalized_symbol,
                event_type=event_type,
                since_minutes=since_minutes,
                limit=bounded_limit,
            )
        except IntegrationUnavailable as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"code": "clickhouse_unavailable", "message": str(error)},
            ) from error
        return {"events": events, "count": len(events)}

    @application.get("/api/v1/ingestion/status", tags=["ingestion"])
    def ingestion_status() -> dict[str, object]:
        current = application.state.integrations
        metric_names = (
            "stock_ingestion_messages_total",
            "stock_ingestion_errors_total",
            "stock_ingestion_connection_events_total",
            "stock_ingestion_event_latency_seconds",
            "stock_ingestion_last_event_timestamp_seconds",
            "stock_spark_query_status",
            "stock_spark_input_records_per_batch",
            "stock_spark_processed_records_per_batch",
            "stock_spark_batch_duration_seconds",
            "stock_spark_query_failures_total",
        )
        metrics_expression = " or ".join(metric_names)
        metrics = integration_result(
            lambda: current.prometheus.query(metrics_expression)
        )
        raw_events = integration_result(current.kafka_test_stream.recent_test_events)
        active_run_result = integration_result(
            lambda: current.airflow.runs(MARKET_STREAMING_DAG_ID, limit=20)
        )
        runs = active_run_result.get("data")
        active_run = next(
            (
                run
                for run in runs
                if isinstance(run, dict) and run.get("state") in {"queued", "running"}
            ),
            None,
        ) if isinstance(runs, list) else None
        run_conf = active_run.get("conf") if isinstance(active_run, dict) else {}
        if not isinstance(run_conf, dict):
            run_conf = {}
        stream_mode = run_conf.get(
            "stream_mode", current.settings.alpaca_stream_mode
        )
        symbols = run_conf.get("symbols", current.settings.alpaca_symbols)
        if stream_mode == "test" and "symbols" not in run_conf:
            symbols = "FAKEPACA"
        channels = run_conf.get("channels", current.settings.alpaca_channels)
        stream_config = {
            "mode": stream_mode,
            "symbols": symbols,
            "channels": channels,
            "active_run_id": (
                active_run.get("dag_run_id", active_run.get("run_id"))
                if isinstance(active_run, dict)
                else None
            ),
            "pipeline_state": active_run.get("state") if active_run else "stopped",
            "pipeline_status": active_run_result.get("status"),
        }
        return {
            "generated_at": datetime.now(UTC).isoformat(),
            "stream_config": stream_config,
            "metrics": metrics,
            "pipeline": active_run_result,
            "test_stream": {
                **raw_events,
                "label": "Alpaca FAKEPACA test stream",
                "data_classification": "simulated, raw-only; not processed market data",
            },
        }

    @application.get("/api/v1/market/status", tags=["market-data"])
    def market_status() -> dict[str, object]:
        return integration_result(application.state.integrations.alpaca_clock.status)

    return application


app = create_app()
