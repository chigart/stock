"""Synchronous local execution of the historical medallion pipeline."""

import logging
from datetime import date
from pathlib import Path
from typing import Protocol

from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.gold import (
    GoldWarehouseClient,
    export_gold_datasets,
)
from stock_market_platform.historical.marts import (
    MartsWarehouseClient,
    mart_row_count_metrics,
    refresh_marts,
)
from stock_market_platform.historical.models import (
    DatasetInventory,
    HistoricalLayerReport,
    HistoricalPipelineReport,
)
from stock_market_platform.historical.spark_silver import SparkSilverTransformer
from stock_market_platform.historical.warehouse import (
    HistoricalWarehouseClient,
    load_silver_to_clickhouse,
)
from stock_market_platform.observability import observe_pipeline_stage
from stock_market_platform.spark.session import create_batch_spark_session

logger = logging.getLogger(__name__)


class HistoricalPipelineClient(
    HistoricalWarehouseClient,
    MartsWarehouseClient,
    GoldWarehouseClient,
    Protocol,
):
    """Client supporting both Core loading and mart refresh operations."""


def run_historical_pipeline(
    inventory: DatasetInventory,
    client: HistoricalPipelineClient,
    *,
    root: Path | None = None,
    batch_size: int = 10_000,
    sample_fraction: float = 1.0,
    categories: tuple[str, ...] | None = None,
    symbols: tuple[str, ...] | None = None,
    files: tuple[str, ...] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    gold_datasets: tuple[str, ...] | None = None,
) -> HistoricalPipelineReport:
    """Run Raw → Bronze → Spark Silver → Core → Marts → Gold in order."""
    logger.info(
        "Starting historical pipeline: files=%d sample_fraction=%s batch_size=%d",
        len(inventory.files),
        sample_fraction,
        batch_size,
        extra={
            "files": len(inventory.files),
            "batch_size": batch_size,
            "sample_fraction": sample_fraction,
        },
    )
    logger.info("Starting historical pipeline stage: Bronze")
    raw_rows = sum(file.row_count for file in inventory.files)
    observe_pipeline_stage(
        "raw",
        lambda: HistoricalLayerReport(
            layer="raw",
            files_processed=len(inventory.files),
            files_skipped=0,
            rows_processed=raw_rows,
            rows_written=0,
        ),
    )
    bronze = observe_pipeline_stage(
        "bronze",
        lambda: BronzeParquetIngestor(root=root, batch_size=batch_size).ingest(
            inventory,
            sample_fraction=sample_fraction,
        ),
    )
    logger.info("Starting historical pipeline stage: Silver")
    spark = create_batch_spark_session()
    spark_context = spark.sparkContext
    logger.info(
        "Spark Silver session ready: application_id=%s ui=%s",
        spark_context.applicationId,
        spark_context.uiWebUrl or "unavailable",
        extra={
            "spark_application_id": spark_context.applicationId,
            "spark_ui_url": spark_context.uiWebUrl,
        },
    )
    try:
        silver = observe_pipeline_stage(
            "silver",
            lambda: SparkSilverTransformer(
                spark,
                root=root,
                batch_size=batch_size,
            ).transform(
                categories=categories,
                symbols=symbols,
                files=files,
                start_date=start_date,
                end_date=end_date,
            ),
        )
    finally:
        spark.stop()
    logger.info("Starting historical pipeline stage: ClickHouse warehouse")
    warehouse = observe_pipeline_stage(
        "core",
        lambda: load_silver_to_clickhouse(
            client,
            root=root,
            batch_size=batch_size,
        ),
    )
    logger.info("Starting historical pipeline stage: analytical marts")
    marts = observe_pipeline_stage(
        "marts",
        lambda: refresh_marts(client),
        metric_reader=lambda tables: mart_row_count_metrics(client, tables),
    )
    logger.info("Starting historical pipeline stage: Gold")
    gold = export_gold_datasets(
        client,
        root=root,
        products=gold_datasets,
        categories=categories,
        symbols=symbols,
        start_date=date.fromisoformat(start_date) if start_date else None,
        end_date=date.fromisoformat(end_date) if end_date else None,
    )
    logger.info("Historical pipeline finished")
    return HistoricalPipelineReport(
        bronze=bronze,
        silver=silver,
        warehouse=warehouse,
        marts=marts,
        gold=gold,
    )
