import importlib
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def dag_bag():
    pytest.importorskip("airflow")
    airflow_models = importlib.import_module("airflow.models")
    dag_directory = (
        Path(__file__).resolve().parents[2] / "infrastructure" / "airflow" / "dags"
    )
    return airflow_models.DagBag(dag_folder=str(dag_directory))


def test_airflow_dags_parse_without_import_errors(dag_bag) -> None:
    assert not dag_bag.import_errors
    assert "historical_batch_pipeline" in dag_bag.dags
    assert "market_streaming_pipeline" in dag_bag.dags


def test_streaming_dag_initializes_before_parallel_stream_tasks(dag_bag) -> None:
    dag = dag_bag.dags["market_streaming_pipeline"]

    assert dag is not None
    assert dag.schedule is None
    assert dag.max_active_runs == 1
    assert dag.get_task("initialize_kafka_topics").downstream_task_ids == {
        "ingest_alpaca",
        "process_market_streams",
    }


def test_historical_spark_ui_uses_the_fixed_port(dag_bag) -> None:
    dag = dag_bag.dags["historical_batch_pipeline"]
    silver_task = dag.get_task("bronze_to_silver")

    assert silver_task.conf["spark.ui.port"] == "4040"
    assert silver_task.conf["spark.port.maxRetries"] == "0"


def test_historical_bronze_uses_spark_and_preserves_task_order(dag_bag) -> None:
    dag = dag_bag.dags["historical_batch_pipeline"]
    bronze_task = dag.get_task("raw_to_bronze")

    assert bronze_task.application.endswith("/historical/spark_bronze_job.py")
    assert bronze_task.downstream_task_ids == {"bronze_to_silver"}
    assert "--raw-root" in bronze_task.application_args
    assert "--sample-fraction" in bronze_task.application_args
