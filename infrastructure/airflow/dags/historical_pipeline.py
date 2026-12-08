"""Local, manually triggered orchestration for the historical batch pipeline."""

import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param
from airflow.sdk.definitions.param import ParamsDict

_PROJECT_SOURCE = "/opt/stock/src"
_BRONZE_JOB = f"{_PROJECT_SOURCE}/stock_market_platform/historical/spark_bronze_job.py"
_SILVER_JOB = f"{_PROJECT_SOURCE}/stock_market_platform/historical/spark_silver_job.py"
_DATASETS = (
    "daily_market_performance",
    "instrument_performance",
    "daily_trading_volume",
    "game_daily_bars",
)


def _cli_params(context: dict[str, Any]) -> dict[str, Any]:
    return context["params"]


def _run_historical_command(command: str, **context: Any) -> None:
    params = _cli_params(context)
    lake_root = str(params["lake_root"])
    args = [
        sys.executable,
        "-m",
        "stock_market_platform.historical.cli",
        command,
    ]
    if command in {"silver", "warehouse", "gold"}:
        args.extend(["--lake-root", lake_root])
    if command == "gold":
        args.extend(["--datasets", *(params.get("gold_datasets") or list(_DATASETS))])
        for option, key in (
            ("--categories", "categories"),
            ("--symbols", "symbols"),
        ):
            values = params.get(key) or []
            if values:
                args.extend([option, *values])
        for option, key in (
            ("--start-date", "start_date"),
            ("--end-date", "end_date"),
        ):
            if params.get(key):
                args.extend([option, str(params[key])])
    subprocess.run(args, check=True, cwd="/opt/airflow")


def _run_core(**context: Any) -> None:
    _run_historical_command("warehouse", **context)


def _run_marts(**context: Any) -> None:
    _run_historical_command("marts", **context)


def _run_gold(**context: Any) -> None:
    _run_historical_command("gold", **context)


with DAG(
    dag_id="historical_batch_pipeline",
    description="Bronze, Spark Silver, ClickHouse Core/Marts, and Gold exports",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=6),
    },
    params=ParamsDict({
        "raw_root": Param(
            f"{os.environ.get('DATA_LAKE_ROOT', '/workspace/stock/data')}/raw",
            type="string",
        ),
        "lake_root": Param(
            os.environ.get("DATA_LAKE_ROOT", "/workspace/stock/data"),
            type="string",
        ),
        "sample_fraction": Param(
            0.05,
            type="number",
            exclusiveMinimum=0,
            maximum=1,
        ),
        "categories": Param([], type="array", items={"type": "string"}),
        "symbols": Param([], type="array", items={"type": "string"}),
        "files": Param([], type="array", items={"type": "string"}),
        "start_date": Param(None, type=["null", "string"], format="date"),
        "end_date": Param(None, type=["null", "string"], format="date"),
        "gold_datasets": Param(
            list(_DATASETS),
            type="array",
            items={"type": "string", "enum": list(_DATASETS)},
        ),
    }),
    tags=["historical", "batch"],
) as dag:
    bronze = SparkSubmitOperator(
        task_id="raw_to_bronze",
        application=_BRONZE_JOB,
        conn_id="spark_default",
        deploy_mode="client",
        name="historical-bronze",
        driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "2g"),
        application_args=[
            "--raw-root",
            "{{ params.raw_root }}",
            "--lake-root",
            "{{ params.lake_root }}",
            "--sample-fraction",
            "{{ params.sample_fraction }}",
            "--selection-json",
            "{{ {'categories': params.categories, 'symbols': params.symbols, "
            "'files': params.files} | tojson }}",
        ],
        conf={
            "spark.ui.port": os.environ.get("SPARK_UI_PORT", "4040"),
            "spark.port.maxRetries": "0",
            "spark.driver.host": os.environ.get(
                "SPARK_DRIVER_HOST", "172.29.240.10"
            ),
            "spark.driver.bindAddress": "0.0.0.0",
        },
        verbose=True,
    )
    silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=_SILVER_JOB,
        conn_id="spark_default",
        deploy_mode="client",
        name="historical-silver",
        driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "2g"),
        application_args=[
            "--lake-root",
            "{{ params.lake_root }}",
            "--continue-on-quality-issues",
            "--selection-json",
            "{{ {'categories': params.categories, 'symbols': params.symbols, "
            "'files': params.files, 'start_date': params.start_date, "
            "'end_date': params.end_date} | tojson }}",
        ],
        conf={
            "spark.ui.port": os.environ.get("SPARK_UI_PORT", "4040"),
            "spark.port.maxRetries": "0",
            "spark.driver.host": os.environ.get(
                "SPARK_DRIVER_HOST", "172.29.240.10"
            ),
            "spark.driver.bindAddress": "0.0.0.0",
        },
        verbose=True,
    )
    core = PythonOperator(task_id="silver_to_core", python_callable=_run_core)
    marts = PythonOperator(task_id="refresh_marts", python_callable=_run_marts)
    gold = PythonOperator(task_id="export_gold", python_callable=_run_gold)

    bronze.set_downstream(silver)
    silver.set_downstream(core)
    core.set_downstream(marts)
    marts.set_downstream(gold)
