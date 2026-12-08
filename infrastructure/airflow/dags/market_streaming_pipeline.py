"""Airflow orchestration for the continuous Alpaca-to-Spark workflow."""

import logging
from datetime import datetime, timezone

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


def _run_alpaca_ingestion() -> None:
    from stock_market_platform.config import load_settings
    from stock_market_platform.ingestion.application import AlpacaIngestionApplication
    from stock_market_platform.providers.alpaca.config import load_alpaca_settings

    AlpacaIngestionApplication(
        load_alpaca_settings(),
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
