"""Historical market-data discovery and quality analysis."""

from stock_market_platform.historical.bronze import BronzeParquetIngestor
from stock_market_platform.historical.discovery import (
    DEFAULT_RAW_DATA_DIR,
    build_ingestion_manifest,
    discover_dataset,
)
from stock_market_platform.historical.gold import export_gold_datasets
from stock_market_platform.historical.ingestion import (
    HistoricalClickHouseIngestor,
    get_ingestion_status,
)
from stock_market_platform.historical.marts import refresh_marts
from stock_market_platform.historical.models import (
    DataQualityIssue,
    DataQualityReport,
    DatasetFileInventory,
    DatasetInventory,
    DatasetManifest,
    GoldDatasetReport,
    GoldExportReport,
    HistoricalDailyBar,
    HistoricalIngestionFileStatus,
    HistoricalIngestionReport,
    HistoricalLayerReport,
    HistoricalPipelineReport,
    NormalizedRowResult,
)
from stock_market_platform.historical.normalization import iter_normalized_records
from stock_market_platform.historical.pipeline import run_historical_pipeline
from stock_market_platform.historical.quality import analyze_dataset
from stock_market_platform.historical.reports import write_json_report
from stock_market_platform.historical.spark_silver import SparkSilverTransformer
from stock_market_platform.historical.warehouse import load_silver_to_clickhouse

__all__ = [
    "DEFAULT_RAW_DATA_DIR",
    "DataQualityIssue",
    "DataQualityReport",
    "BronzeParquetIngestor",
    "DatasetFileInventory",
    "DatasetInventory",
    "DatasetManifest",
    "HistoricalDailyBar",
    "GoldExportReport",
    "GoldDatasetReport",
    "HistoricalClickHouseIngestor",
    "HistoricalIngestionFileStatus",
    "HistoricalIngestionReport",
    "HistoricalLayerReport",
    "HistoricalPipelineReport",
    "SparkSilverTransformer",
    "load_silver_to_clickhouse",
    "run_historical_pipeline",
    "NormalizedRowResult",
    "analyze_dataset",
    "build_ingestion_manifest",
    "refresh_marts",
    "discover_dataset",
    "export_gold_datasets",
    "get_ingestion_status",
    "iter_normalized_records",
    "write_json_report",
]
