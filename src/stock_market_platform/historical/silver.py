"""Canonical Silver Parquet transformation with explicit quality findings."""

import hashlib
import logging
from collections import Counter
from collections.abc import Iterator
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from stock_market_platform.historical.bronze import bronze_files
from stock_market_platform.historical.lake import (
    DATASET_VERSION,
    layer_path,
    partition_value,
    read_layer_manifest,
    write_json_atomic,
)
from stock_market_platform.historical.models import (
    HistoricalDailyBar,
    HistoricalLayerReport,
)
from stock_market_platform.historical.normalization import normalize_source_record

logger = logging.getLogger(__name__)
_SILVER_SCHEMA_VERSION = "2"
_PROGRESS_LOG_INTERVAL = 100_000
_FILE_PROGRESS_INTERVAL = 25
_PRICE_TYPE = pa.decimal256(76, 38)
_SILVER_SCHEMA = pa.schema(
    [
        pa.field("instrument_key", pa.string(), nullable=False),
        pa.field("source_dataset", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_row", pa.int64(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("exchange", pa.string()),
        pa.field("trade_date", pa.date32(), nullable=False),
        pa.field("open", _PRICE_TYPE, nullable=False),
        pa.field("high", _PRICE_TYPE, nullable=False),
        pa.field("low", _PRICE_TYPE, nullable=False),
        pa.field("close", _PRICE_TYPE, nullable=False),
        pa.field("volume", pa.decimal128(38, 0), nullable=False),
        pa.field("adjusted_close", _PRICE_TYPE),
        pa.field("dataset_version", pa.string(), nullable=False),
    ],
    metadata={
        b"layer": b"silver",
        b"schema_version": _SILVER_SCHEMA_VERSION.encode(),
        b"grain": b"one source instrument and session date",
    },
)


def _instrument_key(source_dataset: str, category: str, symbol: str) -> str:
    identity = f"{source_dataset}\0{category}\0{symbol}".encode("utf-8")
    return hashlib.sha256(identity).hexdigest()


def _fingerprint_bar(bar: HistoricalDailyBar) -> str:
    values = [
        str(value.normalize())
        for value in (bar.open, bar.high, bar.low, bar.close, bar.volume)
    ]
    values.append(
        str(bar.adjusted_close.normalize())
        if bar.adjusted_close is not None
        else "None"
    )
    return hashlib.sha256("\0".join(str(value) for value in values).encode()).hexdigest()


def _silver_output_path(
    root: Path,
    *,
    category: str,
    symbol: str,
    file_fingerprint: str,
) -> Path:
    return (
        root
        / f"category={partition_value(category)}"
        / f"symbol={partition_value(symbol)}"
        / f"source={file_fingerprint[:16]}.parquet"
    )


def _source_row(record: dict[str, object]) -> tuple[
    str, str, str, int, str, str, tuple[str, ...], tuple[str, ...]
]:
    string_fields = ("source_dataset", "source_file", "symbol", "category")
    for field in string_fields:
        if not isinstance(record.get(field), str):
            raise RuntimeError(f"Bronze record has an invalid {field}")
    source_row = record.get("source_row")
    dataset_version = record.get("dataset_version")
    columns = record.get("source_columns")
    values = record.get("source_values")
    if (
        type(source_row) is not int
        or not isinstance(dataset_version, str)
        or not isinstance(columns, list)
        or not all(isinstance(value, str) for value in columns)
        or not isinstance(values, list)
        or not all(isinstance(value, str) for value in values)
    ):
        raise RuntimeError("Bronze record has invalid source row metadata")
    return (
        str(record["source_dataset"]),
        str(record["source_file"]),
        str(record["symbol"]),
        source_row,
        str(record["category"]),
        dataset_version,
        tuple(columns),
        tuple(values),
    )


def _silver_record(
    *,
    bar: HistoricalDailyBar,
    source_dataset: str,
    dataset_version: str,
) -> dict[str, object]:
    category = bar.category
    return {
        "instrument_key": _instrument_key(source_dataset, category, bar.symbol),
        "source_dataset": source_dataset,
        "source_file": bar.source_file,
        "source_row": bar.source_row,
        "symbol": bar.symbol,
        "category": category,
        "exchange": category.upper() if category in {"nasdaq", "nyse"} else None,
        "trade_date": bar.trade_date,
        "open": Decimal(bar.open),
        "high": Decimal(bar.high),
        "low": Decimal(bar.low),
        "close": Decimal(bar.close),
        "volume": Decimal(bar.volume),
        "adjusted_close": Decimal(bar.adjusted_close)
        if bar.adjusted_close is not None
        else None,
        "dataset_version": dataset_version,
    }


def _iter_records(path: Path) -> Iterator[dict[str, object]]:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=10_000):
        yield from batch.to_pylist()


class SilverParquetTransformer:
    """Normalize Bronze records into canonical OHLCV rows in bounded batches."""

    def __init__(
        self,
        *,
        root: Path | None = None,
        batch_size: int = 10_000,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        self._root = layer_path("silver", root)
        self._lake_root = self._root.parent
        self._batch_size = batch_size

    def transform(self) -> HistoricalLayerReport:
        manifest_path = self._root / "manifest.json"
        manifest = read_layer_manifest(manifest_path, "silver")
        manifest["schema"] = [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in _SILVER_SCHEMA
        ]
        files = manifest["files"]
        if not isinstance(files, dict):
            raise ValueError(f"Invalid Silver manifest: {manifest_path}")

        files_processed = files_skipped = rows_processed = rows_written = 0
        invalid_rows = duplicate_rows = 0
        issue_counts: Counter[str] = Counter()
        bronze_root = layer_path("bronze", self._lake_root)
        source_files = bronze_files(self._lake_root)
        logger.info(
            "Starting Silver transformation",
            extra={"files": len(source_files), "batch_size": self._batch_size},
        )

        for file_index, (source_file, entry) in enumerate(source_files, start=1):
            if (
                file_index > 1
                and (file_index - 1) % _FILE_PROGRESS_INTERVAL == 0
            ):
                logger.info(
                    "Silver progress: files_completed=%d/%d files_processed=%d files_skipped=%d",
                    file_index - 1,
                    len(source_files),
                    files_processed,
                    files_skipped,
                )
            output_file_value = entry.get("output_file")
            bronze_artifact_fingerprint = entry.get("artifact_fingerprint")
            category = entry.get("category")
            symbol = entry.get("symbol")
            if (
                not isinstance(output_file_value, str)
                or not isinstance(bronze_artifact_fingerprint, str)
                or not isinstance(category, str)
                or not isinstance(symbol, str)
            ):
                raise ValueError(f"Invalid Bronze manifest entry for {source_file}")
            silver_artifact_fingerprint = hashlib.sha256(
                (
                    f"{bronze_artifact_fingerprint}:"
                    f"{_SILVER_SCHEMA_VERSION}:{DATASET_VERSION}"
                ).encode("utf-8")
            ).hexdigest()
            bronze_path = (bronze_root / output_file_value).resolve()
            if not bronze_path.is_relative_to(bronze_root.resolve()):
                raise ValueError("Bronze manifest path escapes the configured lake")
            relative_output = _silver_output_path(
                self._root,
                category=category,
                symbol=symbol,
                file_fingerprint=silver_artifact_fingerprint,
            )
            previous = files.get(source_file)
            if (
                isinstance(previous, dict)
                and previous.get("status") == "complete"
                and previous.get("file_fingerprint")
                == silver_artifact_fingerprint
                and previous.get("schema_version") == _SILVER_SCHEMA_VERSION
                and previous.get("dataset_version") == DATASET_VERSION
                and previous.get("output_file")
                == relative_output.relative_to(self._root).as_posix()
                and relative_output.is_file()
            ):
                files_skipped += 1
                continue

            files_processed += 1
            relative_output.parent.mkdir(parents=True, exist_ok=True)
            pending: list[dict[str, object]] = []
            seen_dates: dict[str, str] = {}
            file_rows_processed = file_rows_written = 0
            next_progress_log = _PROGRESS_LOG_INTERVAL
            file_invalid = file_duplicates = 0
            file_issues: Counter[str] = Counter()
            ingested_at = datetime.now(timezone.utc)
            with TemporaryDirectory(prefix=".silver-", dir=relative_output.parent) as tmp:
                temporary_path = Path(tmp) / relative_output.name
                writer: pq.ParquetWriter | None = None
                try:
                    for record in _iter_records(bronze_path):
                        file_rows_processed += 1
                        rows_processed += 1
                        if file_rows_processed >= next_progress_log:
                            logger.info(
                                "Silver file progress: %s rows_processed=%d",
                                source_file,
                                file_rows_processed,
                            )
                            next_progress_log += _PROGRESS_LOG_INTERVAL
                        (
                            source_dataset_name,
                            record_source_file,
                            record_symbol,
                            source_row_number,
                            record_category,
                            dataset_version,
                            source_columns,
                            source_values,
                        ) = _source_row(record)
                        normalized = normalize_source_record(
                            source_columns=source_columns,
                            source_values=source_values,
                            relative_path=record_source_file,
                            category=record_category,
                            symbol=record_symbol,
                            source_row=source_row_number,
                        )
                        if normalized.bar is None:
                            file_invalid += 1
                            for issue in normalized.issues:
                                file_issues[issue.code] += 1
                            continue

                        bar = normalized.bar
                        bar_key = bar.trade_date.isoformat()
                        fingerprint = _fingerprint_bar(bar)
                        previous_fingerprint = seen_dates.get(bar_key)
                        if previous_fingerprint is not None:
                            file_duplicates += 1
                            file_issues["duplicate_symbol_date"] += 1
                            if previous_fingerprint != fingerprint:
                                file_issues["conflicting_duplicate_symbol_date"] += 1
                            continue
                        seen_dates[bar_key] = fingerprint
                        pending.append(
                            _silver_record(
                                bar=bar,
                                source_dataset=source_dataset_name,
                                dataset_version=dataset_version,
                            )
                        )
                        if len(pending) >= self._batch_size:
                            if writer is None:
                                writer = pq.ParquetWriter(
                                    temporary_path, _SILVER_SCHEMA, compression="zstd"
                                )
                            writer.write_table(
                                pa.Table.from_pylist(pending, schema=_SILVER_SCHEMA)
                            )
                            file_rows_written += len(pending)
                            pending.clear()
                    if pending:
                        if writer is None:
                            writer = pq.ParquetWriter(
                                temporary_path, _SILVER_SCHEMA, compression="zstd"
                            )
                        writer.write_table(
                            pa.Table.from_pylist(pending, schema=_SILVER_SCHEMA)
                        )
                        file_rows_written += len(pending)
                    if writer is None:
                        writer = pq.ParquetWriter(
                            temporary_path, _SILVER_SCHEMA, compression="zstd"
                        )
                    writer.close()
                    writer = None
                    temporary_path.replace(relative_output)
                finally:
                    if writer is not None:
                        writer.close()

            rows_written += file_rows_written
            invalid_rows += file_invalid
            duplicate_rows += file_duplicates
            issue_counts.update(file_issues)
            files[source_file] = {
                "status": "complete",
                "file_fingerprint": silver_artifact_fingerprint,
                "bronze_artifact_fingerprint": bronze_artifact_fingerprint,
                "source_file": source_file,
                "category": category,
                "symbol": symbol,
                "rows_processed": file_rows_processed,
                "rows_written": file_rows_written,
                "invalid_rows": file_invalid,
                "duplicate_rows": file_duplicates,
                "issue_counts": dict(sorted(file_issues.items())),
                "schema_version": _SILVER_SCHEMA_VERSION,
                "dataset_version": DATASET_VERSION,
                "output_file": relative_output.relative_to(self._root).as_posix(),
                "processed_at": ingested_at.isoformat(),
            }
            write_json_atomic(manifest_path, manifest)

        total_invalid = total_duplicates = 0
        total_issues: Counter[str] = Counter()
        for entry in files.values():
            if not isinstance(entry, dict) or entry.get("status") != "complete":
                continue
            total_invalid += int(entry.get("invalid_rows", 0))
            total_duplicates += int(entry.get("duplicate_rows", 0))
            entry_issues = entry.get("issue_counts", {})
            if isinstance(entry_issues, dict):
                total_issues.update(
                    {
                        code: count
                        for code, count in entry_issues.items()
                        if isinstance(code, str) and type(count) is int
                    }
                )
        manifest["quality_summary"] = {
            "invalid_rows": total_invalid,
            "duplicate_rows": total_duplicates,
            "issue_counts": dict(sorted(total_issues.items())),
        }
        write_json_atomic(manifest_path, manifest)
        report = HistoricalLayerReport(
            layer="silver",
            files_processed=files_processed,
            files_skipped=files_skipped,
            rows_processed=rows_processed,
            rows_written=rows_written,
            invalid_rows=invalid_rows,
            duplicate_rows=duplicate_rows,
        )
        logger.info(
            "Silver transformation finished: files_processed=%d files_skipped=%d rows_processed=%d rows_written=%d",
            report.files_processed,
            report.files_skipped,
            report.rows_processed,
            report.rows_written,
            extra={"report": report.model_dump()},
        )
        return report


def silver_files(root: Path | None = None) -> tuple[tuple[str, dict[str, object]], ...]:
    """Return completed Silver file entries in deterministic source order."""
    manifest_path = layer_path("silver", root) / "manifest.json"
    manifest = read_layer_manifest(manifest_path, "silver")
    files = manifest["files"]
    if not isinstance(files, dict):
        raise ValueError(f"Invalid Silver manifest: {manifest_path}")
    return tuple(
        (relative_path, entry)
        for relative_path, entry in sorted(files.items())
        if isinstance(relative_path, str)
        and isinstance(entry, dict)
        and entry.get("status") == "complete"
    )


def load_silver_rows(path: Path) -> Iterator[dict[str, object]]:
    """Stream canonical records from one Silver file."""
    for batch in pq.ParquetFile(path).iter_batches(batch_size=10_000):
        yield from batch.to_pylist()
