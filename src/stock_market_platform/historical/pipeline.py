"""Synchronous local execution of the historical medallion pipeline."""

import logging
from pathlib import Path
from typing import Protocol

from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.marts import (
    MartsWarehouseClient,
    refresh_marts,
)
from stock_market_platform.historical.models import (
    DatasetInventory,
    HistoricalPipelineReport,
)
from stock_market_platform.historical.silver import SilverParquetTransformer
from stock_market_platform.historical.warehouse import (
    HistoricalWarehouseClient,
    load_silver_to_clickhouse,
)

logger = logging.getLogger(__name__)


class HistoricalPipelineClient(
    HistoricalWarehouseClient,
    MartsWarehouseClient,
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
) -> HistoricalPipelineReport:
    """Run Raw → Bronze → Silver → ClickHouse Core → Marts in order."""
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
    bronze = BronzeParquetIngestor(root=root, batch_size=batch_size).ingest(
        inventory,
        sample_fraction=sample_fraction,
    )
    logger.info("Starting historical pipeline stage: Silver")
    silver = SilverParquetTransformer(root=root, batch_size=batch_size).transform()
    logger.info("Starting historical pipeline stage: ClickHouse warehouse")
    warehouse = load_silver_to_clickhouse(
        client,
        root=root,
        batch_size=batch_size,
    )
    logger.info("Starting historical pipeline stage: analytical marts")
    marts = refresh_marts(client)
    logger.info("Historical pipeline finished")
    return HistoricalPipelineReport(
        bronze=bronze,
        silver=silver,
        warehouse=warehouse,
        marts=marts,
    )
