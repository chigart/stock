"""Historical market-data discovery and quality analysis."""

from stock_market_platform.historical.discovery import (
    DEFAULT_RAW_DATA_DIR,
    build_ingestion_manifest,
    discover_dataset,
)
from stock_market_platform.historical.models import (
    DataQualityIssue,
    DataQualityReport,
    DatasetFileInventory,
    DatasetInventory,
    DatasetManifest,
    HistoricalDailyBar,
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
    "NormalizedRowResult",
    "analyze_dataset",
    "build_ingestion_manifest",
    "discover_dataset",
    "iter_normalized_records",
    "write_json_report",
]
