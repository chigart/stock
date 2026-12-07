from __future__ import annotations

from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings, load_spark_settings
from stock_market_platform.spark.metrics import register_event_time_metrics

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

KAFKA_CONNECTOR_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"


def create_spark_session(settings: SparkSettings | None = None) -> SparkSession:
    from pyspark.sql import SparkSession

    spark_settings = settings or load_spark_settings()
    session = (
        SparkSession.Builder()
        .master(spark_settings.master)
        .appName(spark_settings.app_name)
        .config("spark.driver.memory", spark_settings.driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.streaming.checkpointLocation",
            str(spark_settings.checkpoint_dir),
        )
        .config("spark.sql.shuffle.partitions", spark_settings.shuffle_partitions)
        .config("spark.default.parallelism", spark_settings.shuffle_partitions)
        .config("spark.jars.packages", KAFKA_CONNECTOR_PACKAGE)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel(spark_settings.log_level)
    register_event_time_metrics(session)
    return session


def create_batch_spark_session(settings: SparkSettings | None = None) -> SparkSession:
    """Create a Spark session for local or Standalone batch processing."""
    from pyspark.sql import SparkSession

    spark_settings = settings or load_spark_settings()
    session = (
        SparkSession.Builder()
        .master(spark_settings.master)
        .appName("historical-batch-processing")
        .config("spark.driver.memory", spark_settings.driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", spark_settings.shuffle_partitions)
        .config("spark.default.parallelism", spark_settings.shuffle_partitions)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel(spark_settings.log_level)
    return session
