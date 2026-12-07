"""Replay-safe ClickHouse loading from the canonical Silver Parquet layer."""

import logging
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Protocol, TypedDict

from stock_market_platform.clickhouse.schema import QueryResult
from stock_market_platform.historical.lake import layer_path, read_layer_manifest
from stock_market_platform.historical.models import HistoricalLayerReport
from stock_market_platform.historical.spark_silver import (
    load_silver_rows,
    silver_files,
)

logger = logging.getLogger(__name__)
_PROGRESS_LOG_INTERVAL = 100_000
_FILE_PROGRESS_INTERVAL = 25
_CHECKPOINT_TABLE = "staging_historical_load_checkpoints"
_DIM_INSTRUMENT_TABLE = "core_dim_instrument"
_DIM_DATE_TABLE = "core_dim_date"
_FACT_TABLE = "core_fact_daily_bars_yearly"
_MAX_PARTITIONS_PER_INSERT = 100
_FACT_COLUMNS = (
    "instrument_key",
    "source_dataset",
    "dataset_version",
    "source_file",
    "source_row",
    "symbol",
    "category",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "adjusted_close",
    "loaded_at",
)
_INSTRUMENT_COLUMNS = (
    "instrument_key",
    "source_dataset",
    "symbol",
    "category",
    "exchange",
    "first_seen",
    "last_seen",
    "source_files",
    "loaded_at",
)
_DATE_COLUMNS = (
    "date_key",
    "trade_date",
    "year",
    "quarter",
    "month",
    "day",
    "day_of_week",
    "is_weekend",
    "loaded_at",
)


class _InstrumentSummary(TypedDict):
    instrument_key: str
    source_dataset: str
    symbol: str
    category: str
    exchange: str | None
    first_seen: date
    last_seen: date
    source_files: set[str]


class HistoricalWarehouseClient(Protocol):
    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult: ...

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[object]],
        column_names: Sequence[str],
    ) -> None: ...


def _checkpoint(
    client: HistoricalWarehouseClient,
    source_file: str,
) -> tuple[str, bool] | None:
    result = client.query(
        f"""
        SELECT file_fingerprint, completed
        FROM {_CHECKPOINT_TABLE} FINAL
        WHERE source_file = {{source_file:String}}
        LIMIT 1
        """,
        parameters={"source_file": source_file},
    )
    if not result.result_set:
        return None
    if len(result.result_set[0]) != 2:
        raise RuntimeError(f"ClickHouse returned an invalid checkpoint: {source_file}")
    fingerprint, completed = result.result_set[0]
    if isinstance(fingerprint, bytes):
        try:
            fingerprint = fingerprint.decode("ascii")
        except UnicodeDecodeError as error:
            raise RuntimeError(
                f"ClickHouse returned an invalid checkpoint: {source_file}"
            ) from error
    if (
        not isinstance(fingerprint, str)
        or type(completed) not in (bool, int)
        or completed not in (False, True, 0, 1)
    ):
        raise RuntimeError(f"ClickHouse returned an invalid checkpoint: {source_file}")
    return fingerprint, bool(completed)


def _validate_silver_row(record: dict[str, object]) -> tuple[object, ...]:
    strings = (
        "instrument_key",
        "source_dataset",
        "dataset_version",
        "source_file",
        "symbol",
        "category",
    )
    if any(not isinstance(record.get(field), str) for field in strings):
        raise RuntimeError("Silver Parquet record contains invalid string metadata")
    if type(record.get("source_row")) is not int:
        raise RuntimeError("Silver Parquet record contains an invalid source row")
    if not isinstance(record.get("trade_date"), date):
        raise RuntimeError("Silver Parquet record contains an invalid trade date")
    if record.get("exchange") is not None and not isinstance(record["exchange"], str):
        raise RuntimeError("Silver Parquet record contains an invalid exchange")
    decimal_fields = ("open", "high", "low", "close", "volume")
    numeric_values: dict[str, Decimal] = {}
    for field in decimal_fields:
        value = record.get(field)
        if not isinstance(value, (str, Decimal)):
            raise RuntimeError("Silver Parquet record contains invalid numeric values")
        try:
            number = Decimal(value)
        except InvalidOperation as error:
            raise RuntimeError(
                "Silver Parquet record contains invalid numeric values"
            ) from error
        if not number.is_finite():
            raise RuntimeError("Silver Parquet record contains invalid numeric values")
        numeric_values[field] = number
    adjusted_value = record.get("adjusted_close")
    if adjusted_value in (None, ""):
        adjusted_close = None
    elif isinstance(adjusted_value, (str, Decimal)):
        try:
            adjusted_close = Decimal(adjusted_value)
        except InvalidOperation as error:
            raise RuntimeError(
                "Silver Parquet record contains invalid adjusted close"
            ) from error
        if not adjusted_close.is_finite():
            raise RuntimeError("Silver Parquet record contains invalid adjusted close")
    else:
        raise RuntimeError("Silver Parquet record contains invalid adjusted close")
    return tuple(
        adjusted_close
        if field == "adjusted_close"
        else numeric_values[field]
        if field in numeric_values
        else record[field]
        for field in _FACT_COLUMNS[:-1]
    )


def _silver_manifest(root: Path) -> dict[str, object]:
    manifest_path = layer_path("silver", root) / "manifest.json"
    manifest = read_layer_manifest(manifest_path, "silver")
    if not isinstance(manifest.get("files"), dict):
        raise ValueError(f"Invalid Silver manifest: {manifest_path}")
    return manifest


def load_silver_to_clickhouse(
    client: HistoricalWarehouseClient,
    *,
    root: Path | None = None,
    batch_size: int = 10_000,
) -> HistoricalLayerReport:
    """Load Silver into the conformed dimensions and daily-bar fact."""
    if batch_size < 1:
        raise ValueError("batch_size must be greater than zero")
    selected_root = layer_path("silver", root).parent
    silver_manifest = _silver_manifest(selected_root)
    manifest_entries = silver_manifest["files"]
    if not isinstance(manifest_entries, dict):
        raise ValueError("Invalid Silver manifest entries")

    files_processed = files_skipped = rows_processed = rows_written = 0
    loaded_at = datetime.now(timezone.utc)
    instruments: dict[str, _InstrumentSummary] = {}
    dates: set[date] = set()
    pending_rows: list[tuple[object, ...]] = []
    pending_checkpoints: list[tuple[object, ...]] = []
    source_files = silver_files(selected_root)
    logger.info(
        "Starting ClickHouse historical warehouse load",
        extra={"files": len(source_files), "batch_size": batch_size},
    )

    def flush() -> None:
        nonlocal rows_written
        if pending_rows:
            rows_by_year: dict[int, list[tuple[object, ...]]] = {}
            for fact_row in pending_rows:
                trade_date = fact_row[7]
                if not isinstance(trade_date, date):
                    raise RuntimeError(
                        "Silver Parquet record contains an invalid trade date"
                    )
                rows_by_year.setdefault(trade_date.year, []).append(fact_row)
            years = sorted(rows_by_year)
            for start in range(0, len(years), _MAX_PARTITIONS_PER_INSERT):
                selected_years = years[start : start + _MAX_PARTITIONS_PER_INSERT]
                batch = [row for year in selected_years for row in rows_by_year[year]]
                client.insert(_FACT_TABLE, batch, _FACT_COLUMNS)
                rows_written += len(batch)
            pending_rows.clear()
        if pending_checkpoints:
            client.insert(
                _CHECKPOINT_TABLE,
                pending_checkpoints,
                [
                    "source_file",
                    "file_fingerprint",
                    "rows_loaded",
                    "completed",
                    "updated_at",
                ],
            )
            pending_checkpoints.clear()

    for file_index, (source_file, entry) in enumerate(source_files, start=1):
        if file_index > 1 and (file_index - 1) % _FILE_PROGRESS_INTERVAL == 0:
            logger.info(
                "Warehouse progress: files_completed=%d/%d files_processed=%d files_skipped=%d",
                file_index - 1,
                len(source_files),
                files_processed,
                files_skipped,
            )
        file_fingerprint = entry.get("file_fingerprint")
        output_file = entry.get("output_file")
        if not isinstance(file_fingerprint, str) or not isinstance(output_file, str):
            raise ValueError(f"Invalid Silver manifest entry for {source_file}")
        silver_path = (layer_path("silver", selected_root) / output_file).resolve()
        if not silver_path.is_relative_to(
            layer_path("silver", selected_root).resolve()
        ):
            raise ValueError("Silver manifest path escapes the configured lake")
        checkpoint = _checkpoint(client, source_file)
        already_loaded = (
            checkpoint is not None
            and checkpoint[0] == file_fingerprint
            and checkpoint[1]
        )
        files_skipped += int(already_loaded)
        if not already_loaded:
            files_processed += 1

        file_rows = 0
        next_progress_log = _PROGRESS_LOG_INTERVAL

        for record in load_silver_rows(silver_path):
            row = _validate_silver_row(record)
            rows_processed += 1
            file_rows += 1
            if file_rows >= next_progress_log:
                logger.info(
                    "Warehouse file progress: %s rows_processed=%d",
                    source_file,
                    file_rows,
                )
                next_progress_log += _PROGRESS_LOG_INTERVAL
            trade_date = record["trade_date"]
            if not isinstance(trade_date, date):
                raise RuntimeError(
                    "Silver Parquet record contains an invalid trade date"
                )
            dates.add(trade_date)
            instrument_key = str(record["instrument_key"])
            summary = instruments.get(instrument_key)
            if summary is None:
                new_summary: _InstrumentSummary = {
                    "instrument_key": instrument_key,
                    "source_dataset": str(record["source_dataset"]),
                    "symbol": str(record["symbol"]),
                    "category": str(record["category"]),
                    "exchange": (
                        str(record["exchange"])
                        if record["exchange"] is not None
                        else None
                    ),
                    "first_seen": trade_date,
                    "last_seen": trade_date,
                    "source_files": set(),
                }
                summary = new_summary
                instruments[instrument_key] = summary
            summary["first_seen"] = min(summary["first_seen"], trade_date)
            summary["last_seen"] = max(summary["last_seen"], trade_date)
            summary["source_files"].add(str(record["source_file"]))

            if already_loaded:
                continue
            pending_rows.append((*row, loaded_at))
            if len(pending_rows) >= batch_size:
                flush()

        if not already_loaded:
            pending_checkpoints.append(
                (source_file, file_fingerprint, file_rows, True, loaded_at)
            )

    flush()
    instrument_rows = [
        (
            summary["instrument_key"],
            summary["source_dataset"],
            summary["symbol"],
            summary["category"],
            summary["exchange"],
            summary["first_seen"],
            summary["last_seen"],
            sorted(summary["source_files"]),
            loaded_at,
        )
        for summary in instruments.values()
    ]
    for start in range(0, len(instrument_rows), batch_size):
        client.insert(
            _DIM_INSTRUMENT_TABLE,
            instrument_rows[start : start + batch_size],
            _INSTRUMENT_COLUMNS,
        )

    date_rows = []
    for trade_date in sorted(dates):
        date_rows.append(
            (
                int(trade_date.strftime("%Y%m%d")),
                trade_date,
                trade_date.year,
                (trade_date.month - 1) // 3 + 1,
                trade_date.month,
                trade_date.day,
                trade_date.isoweekday(),
                trade_date.isoweekday() >= 6,
                loaded_at,
            )
        )
    for start in range(0, len(date_rows), batch_size):
        client.insert(
            _DIM_DATE_TABLE,
            date_rows[start : start + batch_size],
            _DATE_COLUMNS,
        )

    report = HistoricalLayerReport(
        layer="warehouse",
        files_processed=files_processed,
        files_skipped=files_skipped,
        rows_processed=rows_processed,
        rows_written=rows_written,
    )
    logger.info(
        "ClickHouse historical warehouse load finished: files_processed=%d files_skipped=%d rows_processed=%d rows_written=%d",
        report.files_processed,
        report.files_skipped,
        report.rows_processed,
        report.rows_written,
        extra={"report": report.model_dump()},
    )
    return report
