"""Replay-safe Spark Batch transformation from Bronze to canonical Silver."""

import hashlib
import json
import logging
import shutil
from collections.abc import Iterator, Sequence
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import pyarrow.dataset as ds

from stock_market_platform.historical.bronze import bronze_files
from stock_market_platform.historical.lake import (
    DATASET_VERSION,
    layer_path,
    partition_value,
    read_layer_manifest,
    write_json_atomic,
)
from stock_market_platform.historical.models import HistoricalLayerReport
from stock_market_platform.historical.spark_silver_frame import (
    _QUALITY_FLAGS,
    _SILVER_COLUMNS,
    build_silver_frame,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)
_SILVER_SCHEMA_VERSION = "3"
_STRING_FIELDS = frozenset(
    {
        "instrument_key",
        "source_dataset",
        "source_file",
        "symbol",
        "category",
        "exchange",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "adjusted_close",
        "dataset_version",
    }
)


def _selection_date(value: date | str | None, name: str) -> date | None:
    if value is None or isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"{name} must use YYYY-MM-DD format") from error


def _selection_fingerprint(
    *,
    categories: Sequence[str] | None,
    symbols: Sequence[str] | None,
    files: Sequence[str] | None,
    start_date: date | None,
    end_date: date | None,
) -> str:
    selection = {
        "categories": sorted(value.casefold() for value in categories or ()),
        "symbols": sorted(value.upper() for value in symbols or ()),
        "files": sorted(Path(value).as_posix() for value in files or ()),
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": end_date.isoformat() if end_date else None,
    }
    encoded = json.dumps(selection, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _output_path(
    root: Path,
    *,
    category: str,
    symbol: str,
    artifact_fingerprint: str,
) -> Path:
    return (
        root
        / f"category={partition_value(category)}"
        / f"symbol={partition_value(symbol)}"
        / f"source={artifact_fingerprint[:16]}"
    )


def _safe_parquet_path(root: Path, relative_path: str) -> Path:
    path = (root / relative_path).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError("Bronze manifest path escapes the configured lake")
    return path


def _silver_schema() -> list[dict[str, object]]:
    return [
        {
            "name": name,
            "type": (
                "string"
                if name in _STRING_FIELDS
                else "date"
                if name == "trade_date"
                else "int64"
            ),
            "nullable": name in {"exchange", "adjusted_close"},
        }
        for name in _SILVER_COLUMNS
    ]


def _quality_summary(files: dict[str, object]) -> dict[str, object]:
    invalid_rows = duplicate_rows = 0
    issue_counts: dict[str, int] = {}
    for entry in files.values():
        if not isinstance(entry, dict):
            continue
        invalid_rows += int(entry.get("invalid_rows", 0))
        duplicate_rows += int(entry.get("duplicate_rows", 0))
        file_issues = entry.get("issue_counts", {})
        if isinstance(file_issues, dict):
            for code, count in file_issues.items():
                if isinstance(code, str) and type(count) is int:
                    issue_counts[code] = issue_counts.get(code, 0) + count
    return {
        "invalid_rows": invalid_rows,
        "duplicate_rows": duplicate_rows,
        "issue_counts": dict(sorted(issue_counts.items())),
    }


class SparkSilverTransformer:
    """Normalize Bronze rows with Spark and write bounded, replay-safe Parquet."""

    def __init__(
        self,
        spark: "SparkSession",
        *,
        root: Path | None = None,
        batch_size: int = 10_000,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        self._spark = spark
        self._root = layer_path("silver", root)
        self._lake_root = self._root.parent
        self._batch_size = batch_size

    def transform(
        self,
        *,
        categories: Sequence[str] | None = None,
        symbols: Sequence[str] | None = None,
        files: Sequence[str] | None = None,
        start_date: date | str | None = None,
        end_date: date | str | None = None,
    ) -> HistoricalLayerReport:
        from pyspark import StorageLevel
        from pyspark.sql import functions as F

        selected_start = _selection_date(start_date, "start_date")
        selected_end = _selection_date(end_date, "end_date")
        if (
            selected_start is not None
            and selected_end is not None
            and selected_start > selected_end
        ):
            raise ValueError("start_date must be on or before end_date")

        selection_fingerprint = _selection_fingerprint(
            categories=categories,
            symbols=symbols,
            files=files,
            start_date=selected_start,
            end_date=selected_end,
        )
        manifest_path = self._root / "manifest.json"
        manifest = read_layer_manifest(manifest_path, "silver")
        manifest["schema_version"] = _SILVER_SCHEMA_VERSION
        manifest["schema"] = _silver_schema()
        files_manifest = manifest["files"]
        if not isinstance(files_manifest, dict):
            raise ValueError(f"Invalid Silver manifest: {manifest_path}")
        if manifest.get("selection_fingerprint") != selection_fingerprint:
            files_manifest = {}
            manifest["files"] = files_manifest
            manifest["selection_fingerprint"] = selection_fingerprint

        category_filter = {category.casefold() for category in categories or ()}
        file_filter = {Path(file).as_posix() for file in files or ()}
        source_entries = tuple(
            (source_file, entry)
            for source_file, entry in bronze_files(self._lake_root)
            if (
                not category_filter
                or str(entry.get("category", "")).casefold() in category_filter
            )
            and (not file_filter or source_file in file_filter)
        )
        files_processed = files_skipped = rows_processed = rows_written = 0
        invalid_rows = duplicate_rows = 0
        logger.info(
            "Starting Spark Silver transformation: source_files=%d",
            len(source_entries),
            extra={"source_files": len(source_entries)},
        )

        for file_index, (source_file, entry) in enumerate(source_entries, start=1):
            source_columns = entry.get("source_columns")
            output_file = entry.get("output_file")
            bronze_fingerprint = entry.get("artifact_fingerprint")
            category = entry.get("category")
            symbol = entry.get("symbol")
            if (
                not isinstance(source_columns, list)
                or not all(isinstance(value, str) for value in source_columns)
                or not isinstance(output_file, str)
                or not isinstance(bronze_fingerprint, str)
                or not isinstance(category, str)
                or not isinstance(symbol, str)
            ):
                raise ValueError(f"Invalid Bronze manifest entry for {source_file}")

            logger.info(
                "Spark Silver progress: input %d/%d, processed=%d skipped=%d "
                "rows_processed=%d rows_written=%d category=%s symbol=%s",
                file_index,
                len(source_entries),
                files_processed,
                files_skipped,
                rows_processed,
                rows_written,
                category,
                symbol,
                extra={
                    "file_index": file_index,
                    "total_files": len(source_entries),
                    "files_processed": files_processed,
                    "files_skipped": files_skipped,
                    "rows_processed": rows_processed,
                    "rows_written": rows_written,
                    "category": category,
                    "symbol": symbol,
                },
            )

            fingerprint = hashlib.sha256(
                (
                    f"{bronze_fingerprint}:{selection_fingerprint}:"
                    f"{_SILVER_SCHEMA_VERSION}:{DATASET_VERSION}"
                ).encode("utf-8")
            ).hexdigest()
            output_path = _output_path(
                self._root,
                category=category,
                symbol=symbol,
                artifact_fingerprint=fingerprint,
            )
            previous = files_manifest.get(source_file)
            if (
                isinstance(previous, dict)
                and previous.get("file_fingerprint") == fingerprint
                and (
                    (
                        previous.get("status") == "complete"
                        and previous.get("output_file")
                        == output_path.relative_to(self._root).as_posix()
                        and output_path.is_dir()
                    )
                    or previous.get("status") == "complete_empty"
                )
            ) or (
                isinstance(previous, dict)
                and previous.get("file_fingerprint") == fingerprint
                and previous.get("status") == "invalid_schema"
            ):
                files_skipped += 1
                continue

            bronze_path = _safe_parquet_path(
                layer_path("bronze", self._lake_root),
                output_file,
            )
            frame, missing_columns, duplicate_columns = build_silver_frame(
                self._spark,
                bronze_path,
                source_columns=tuple(source_columns),
                symbols=symbols,
                start_date=selected_start,
                end_date=selected_end,
            )
            if frame is None:
                files_processed += 1
                files_manifest[source_file] = {
                    "status": "invalid_schema",
                    "file_fingerprint": fingerprint,
                    "bronze_artifact_fingerprint": bronze_fingerprint,
                    "source_file": source_file,
                    "category": category,
                    "symbol": symbol,
                    "missing_columns": list(missing_columns),
                    "duplicate_columns": list(duplicate_columns),
                    "issue_counts": {
                        "missing_columns": int(bool(missing_columns)),
                        "duplicate_columns": int(bool(duplicate_columns)),
                    },
                    "schema_version": _SILVER_SCHEMA_VERSION,
                    "dataset_version": DATASET_VERSION,
                }
                write_json_atomic(manifest_path, manifest)
                continue

            files_processed += 1
            cached = frame.persist(StorageLevel.DISK_ONLY)
            aggregates = [
                F.count(F.lit(1)).alias("rows_processed"),
                F.sum(F.col("_invalid").cast("long")).alias("invalid_rows"),
                F.sum(
                    F.when(~F.col("_invalid") & (F.col("_duplicate_rank") > 1), 1)
                    .otherwise(0)
                ).alias("duplicate_rows"),
                F.sum(
                    F.when(~F.col("_invalid") & (F.col("_duplicate_rank") == 1), 1)
                    .otherwise(0)
                ).alias("rows_written"),
                *[
                    F.sum(F.col(f"_q_{flag}").cast("long")).alias(flag)
                    for flag in _QUALITY_FLAGS
                ],
            ]
            try:
                aggregate_row = cached.agg(*aggregates).first()
                if aggregate_row is None:
                    raise RuntimeError("Spark aggregation returned no result row")
                values = aggregate_row.asDict()
                file_rows_processed = int(values["rows_processed"] or 0)
                file_invalid = int(values["invalid_rows"] or 0)
                file_duplicates = int(values["duplicate_rows"] or 0)
                file_rows_written = int(values["rows_written"] or 0)
                issue_counts = {
                    flag: int(values.get(flag) or 0)
                    for flag in _QUALITY_FLAGS
                    if int(values.get(flag) or 0) > 0
                }
                if file_duplicates:
                    issue_counts["duplicate_symbol_date"] = file_duplicates
                output_rows = cached.filter(
                    ~F.col("_invalid") & (F.col("_duplicate_rank") == 1)
                ).select(*_SILVER_COLUMNS)
                if file_rows_written:
                    output_path.parent.mkdir(parents=True, exist_ok=True)
                    temporary_path = output_path.with_name(
                        f".{output_path.name}.tmp-{uuid4().hex}"
                    )
                    try:
                        output_rows.write.mode("errorifexists").option(
                            "maxRecordsPerFile", self._batch_size
                        ).parquet(str(temporary_path))
                        if output_path.exists():
                            shutil.rmtree(output_path)
                        temporary_path.replace(output_path)
                    except BaseException:
                        if temporary_path.exists():
                            shutil.rmtree(temporary_path)
                        raise
            finally:
                cached.unpersist()

            rows_processed += file_rows_processed
            invalid_rows += file_invalid
            duplicate_rows += file_duplicates
            rows_written += file_rows_written
            file_entry: dict[str, object] = {
                "status": "complete" if file_rows_written else "complete_empty",
                "file_fingerprint": fingerprint,
                "bronze_artifact_fingerprint": bronze_fingerprint,
                "source_file": source_file,
                "category": category,
                "symbol": symbol,
                "rows_processed": file_rows_processed,
                "rows_written": file_rows_written,
                "invalid_rows": file_invalid,
                "duplicate_rows": file_duplicates,
                "issue_counts": dict(sorted(issue_counts.items())),
                "schema_version": _SILVER_SCHEMA_VERSION,
                "dataset_version": DATASET_VERSION,
            }
            if file_rows_written:
                file_entry["output_file"] = output_path.relative_to(
                    self._root
                ).as_posix()
            files_manifest[source_file] = file_entry
            write_json_atomic(manifest_path, manifest)

        quality_summary = _quality_summary(files_manifest)
        manifest["quality_summary"] = quality_summary
        write_json_atomic(manifest_path, manifest)
        quality_issues = quality_summary.get("issue_counts")
        if not isinstance(quality_issues, dict) or any(
            not isinstance(code, str) or type(count) is not int
            for code, count in quality_issues.items()
        ):
            raise RuntimeError("Silver quality summary contains invalid issue counts")
        report = HistoricalLayerReport(
            layer="silver",
            files_processed=files_processed,
            files_skipped=files_skipped,
            rows_processed=rows_processed,
            rows_written=rows_written,
            invalid_rows=invalid_rows,
            duplicate_rows=duplicate_rows,
            quality_issues=quality_issues,
        )
        logger.info(
            "Spark Silver transformation finished: files_processed=%d files_skipped=%d rows_processed=%d rows_written=%d",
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
        (source_file, entry)
        for source_file, entry in sorted(files.items())
        if isinstance(source_file, str)
        and isinstance(entry, dict)
        and entry.get("status") == "complete"
    )


def load_silver_rows(path: Path) -> Iterator[dict[str, object]]:
    """Stream canonical records from one Spark Parquet output directory."""
    dataset = ds.dataset(path, format="parquet")
    for batch in dataset.scanner(batch_size=10_000).to_batches():
        yield from batch.to_pylist()
