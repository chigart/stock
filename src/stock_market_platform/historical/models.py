"""Typed contracts for historical dataset discovery and quality reporting."""

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class HistoricalDailyBar(BaseModel):
    """Canonical daily bar with its original dataset lineage."""

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    trade_date: date
    symbol: str = Field(min_length=1)
    category: str = Field(min_length=1)
    open: Decimal = Field(gt=0, allow_inf_nan=False)
    high: Decimal = Field(gt=0, allow_inf_nan=False)
    low: Decimal = Field(gt=0, allow_inf_nan=False)
    close: Decimal = Field(gt=0, allow_inf_nan=False)
    volume: Decimal = Field(ge=0, allow_inf_nan=False)
    adjusted_close: Decimal | None = Field(default=None, gt=0, allow_inf_nan=False)
    source_file: str = Field(min_length=1)
    source_row: int = Field(ge=2)

    @model_validator(mode="after")
    def validate_ohlc(self) -> "HistoricalDailyBar":
        if self.high < max(self.open, self.low, self.close):
            raise ValueError("high must be greater than or equal to open, low, close")
        if self.low > min(self.open, self.high, self.close):
            raise ValueError("low must be less than or equal to open, high, close")
        if self.volume != self.volume.to_integral_value():
            raise ValueError("volume must be a whole number")
        return self


class DatasetFileInventory(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    relative_path: str
    category: str
    symbol: str
    size_bytes: int = Field(ge=0)
    columns: tuple[str, ...]
    row_count: int = Field(ge=0)
    min_date: date | None
    max_date: date | None
    missing_columns: tuple[str, ...] = ()
    duplicate_columns: tuple[str, ...] = ()
    date_parse_errors: int = Field(default=0, ge=0)
    row_width_errors: int = Field(default=0, ge=0)


class DatasetInventory(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    root: Path
    files: tuple[DatasetFileInventory, ...]


class DatasetManifestFile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    relative_path: str
    category: str
    symbol: str
    size_bytes: int = Field(ge=0)


class DatasetManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    manifest_version: int = 1
    dataset: str = "paultimothymooney/stock-market-data"
    root: Path
    files: tuple[DatasetManifestFile, ...]


class DataQualityIssue(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    code: str
    message: str
    field: str | None = None


class NormalizedRowResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    source_file: str
    symbol: str
    source_row: int | None
    bar: HistoricalDailyBar | None
    source_columns: tuple[str, ...] = ()
    source_values: tuple[str, ...] = ()
    issues: tuple[DataQualityIssue, ...] = ()


class SymbolQualitySummary(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    valid_rows: int = Field(default=0, ge=0)
    invalid_rows: int = Field(default=0, ge=0)
    min_date: date | None = None
    max_date: date | None = None


class DataQualityReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    files_processed: int = Field(ge=0)
    rows_seen: int = Field(ge=0)
    valid_rows: int = Field(ge=0)
    invalid_rows: int = Field(ge=0)
    file_errors: int = Field(ge=0)
    duplicate_records: int = Field(ge=0)
    overlapping_symbol_dates: int = Field(ge=0)
    inconsistent_category_overlaps: int = Field(ge=0)
    category_overlap_counts: dict[str, int]
    symbols_in_multiple_categories: dict[str, tuple[str, ...]]
    issue_counts: dict[str, int]
    symbols: dict[str, SymbolQualitySummary]


class HistoricalIngestionReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    files_processed: int = Field(ge=0)
    files_skipped: int = Field(ge=0)
    rows_processed: int = Field(ge=0)
    rows_inserted: int = Field(ge=0)
    invalid_rows: int = Field(ge=0)
    file_errors: int = Field(ge=0)
    batches_inserted: int = Field(ge=0)
    issue_counts: dict[str, int]


class HistoricalLayerReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    layer: str
    files_processed: int = Field(ge=0)
    files_skipped: int = Field(ge=0)
    rows_processed: int = Field(ge=0)
    rows_written: int = Field(ge=0)
    invalid_rows: int = Field(default=0, ge=0)
    duplicate_rows: int = Field(default=0, ge=0)
    quality_issues: dict[str, int] = Field(default_factory=dict)


class GoldDatasetReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    dataset: str
    relative_path: str
    rows_written: int = Field(ge=0)
    sha256: str = Field(min_length=64, max_length=64)
    schema_version: str


class GoldExportReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    datasets: tuple[GoldDatasetReport, ...]


class HistoricalPipelineReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    bronze: HistoricalLayerReport
    silver: HistoricalLayerReport
    warehouse: HistoricalLayerReport
    marts: tuple[str, ...]
    gold: tuple[GoldDatasetReport, ...] = ()


class HistoricalIngestionFileStatus(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    dataset_root: str
    source_file: str
    file_fingerprint: str
    last_source_row: int = Field(ge=0)
    completed: bool
    updated_at: datetime

    @field_validator("updated_at")
    @classmethod
    def normalize_updated_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
