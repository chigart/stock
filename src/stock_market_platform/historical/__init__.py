"""Historical market-data discovery and quality analysis."""

from stock_market_platform.historical.discovery import (
    DEFAULT_RAW_DATA_DIR,
    build_ingestion_manifest,
    discover_dataset,
)
from stock_market_platform.historical.ingestion import (
    HistoricalClickHouseIngestor,
    get_ingestion_status,
)
from stock_market_platform.historical.models import (
    DataQualityIssue,
    DataQualityReport,
    DatasetFileInventory,
    DatasetInventory,
    DatasetManifest,
    HistoricalDailyBar,
    HistoricalIngestionFileStatus,
    HistoricalIngestionReport,
    NormalizedRowResult,
)
from stock_market_platform.historical.normalization import iter_normalized_records
from stock_market_platform.historical.quality import analyze_dataset
from stock_market_platform.historical.reports import write_json_report

__all__ = [
    "DEFAULT_RAW_DATA_DIR",
    "DataQualityIssue",
    "DataQualityReport",
    "DatasetFileInventory",
    "DatasetInventory",
    "DatasetManifest",
    "HistoricalDailyBar",
    "HistoricalClickHouseIngestor",
    "HistoricalIngestionFileStatus",
    "HistoricalIngestionReport",
    "NormalizedRowResult",
    "analyze_dataset",
    "build_ingestion_manifest",
    "discover_dataset",
    "get_ingestion_status",
    "iter_normalized_records",
    "write_json_report",
]
