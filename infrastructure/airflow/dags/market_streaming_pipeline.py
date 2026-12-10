"""Airflow orchestration for the continuous Alpaca-to-Spark workflow."""

import logging
import os
from datetime import datetime, timezone
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

logger = logging.getLogger(__name__)


def _initialize_topics() -> None:
    from stock_market_platform.config import load_settings
    from stock_market_platform.kafka.admin import KafkaAdmin
    from stock_market_platform.kafka.topics import initialize_topics

    initialized = initialize_topics(KafkaAdmin(load_settings()))
    for name, created in initialized:
        status = "Created" if created else "Verified existing"
        logger.info("%s Kafka topic %s", status, name)


def _run_alpaca_ingestion(**context: Any) -> None:
    from stock_market_platform.config import load_settings
    from stock_market_platform.ingestion.application import AlpacaIngestionApplication
    from stock_market_platform.providers.alpaca.config import load_alpaca_settings

    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run is not None else {}
    if conf is None:
        conf = {}
    if not isinstance(conf, dict):
        raise ValueError("Airflow DAG run conf must be an object")

    environment = dict(os.environ)
    stream_mode = conf.get("stream_mode")
    if stream_mode is not None:
        if stream_mode not in {"live", "test"}:
            raise ValueError("stream_mode must be 'live' or 'test'")
        environment["ALPACA_STREAM_MODE"] = stream_mode
    if stream_mode == "test" and "symbols" not in conf:
        environment["ALPACA_SYMBOLS"] = "FAKEPACA"

    for key, environment_key in (
        ("symbols", "ALPACA_SYMBOLS"),
        ("channels", "ALPACA_CHANNELS"),
    ):
        value = conf.get(key)
        if value is None:
            continue
        if isinstance(value, list) and all(isinstance(item, str) for item in value):
            value = ",".join(value)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} must be a non-empty string or string list")
        environment[environment_key] = value

    AlpacaIngestionApplication(
        load_alpaca_settings(environment),
        load_settings(),
    ).run()


def _run_market_streaming() -> None:
    from stock_market_platform.config import load_spark_settings
    from stock_market_platform.spark.application import run_streaming_application

    settings = load_spark_settings().model_copy(update={"master": "local[2]"})
    if run_streaming_application(settings):
        raise RuntimeError("Spark streaming application stopped with failures")


with DAG(
    dag_id="market_streaming_pipeline",
    description="Run Alpaca ingestion and Spark market-data processing",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["market-data", "streaming"],
) as dag:
    initialize_topics = PythonOperator(
        task_id="initialize_kafka_topics",
        python_callable=_initialize_topics,
    )
    ingest = PythonOperator(
        task_id="ingest_alpaca",
        python_callable=_run_alpaca_ingestion,
    )
    process = PythonOperator(
        task_id="process_market_streams",
        python_callable=_run_market_streaming,
    )

    initialize_topics.set_downstream([ingest, process])
