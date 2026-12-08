"""Batch Spark transformations for compatible Bronze source files."""

import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from stock_market_platform.historical.spark_silver_frame import (
    _QUALITY_FLAGS,
    _SILVER_COLUMNS,
    build_silver_frame,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class SilverBatchFile:
    source_file: str
    source_columns: tuple[str, ...]
    bronze_path: Path
    output_path: Path


@dataclass(frozen=True)
class SilverBatchResult:
    rows_processed: int
    rows_written: int
    invalid_rows: int
    duplicate_rows: int
    issue_counts: dict[str, int]


def process_silver_batch(
    spark: "SparkSession",
    files: Sequence[SilverBatchFile],
    *,
    symbols: Sequence[str] | None,
    start_date: date | None,
    end_date: date | None,
    max_records_per_file: int,
) -> dict[str, SilverBatchResult]:
    """Transform a batch sharing one header with one aggregate and one write."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    if not files:
        return {}
    source_columns = files[0].source_columns
    if any(file.source_columns != source_columns for file in files):
        raise ValueError("A Silver batch must contain identical source headers")

    frame, missing_columns, duplicate_columns = build_silver_frame(
        spark,
        [file.bronze_path for file in files],
        source_columns=source_columns,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
    )
    if frame is None:
        raise ValueError(
            "Cannot process an invalid Bronze schema in a Spark Silver batch: "
            f"missing={missing_columns}, duplicate={duplicate_columns}"
        )

    file_ids = {
        file.source_file: f"file_{index:04d}" for index, file in enumerate(files)
    }
    file_id_map = F.create_map(
        *(
            expression
            for source_file, file_id in file_ids.items()
            for expression in (F.lit(source_file), F.lit(file_id))
        )
    )
    cached = frame.withColumn(
        "_batch_file_id",
        F.element_at(file_id_map, F.col("source_file")),
    ).persist(StorageLevel.DISK_ONLY)
    results = {file.source_file: SilverBatchResult(0, 0, 0, 0, {}) for file in files}
    aggregate_expressions = [
        F.count(F.lit(1)).alias("rows_processed"),
        F.sum(F.col("_invalid").cast("long")).alias("invalid_rows"),
        F.sum(
            F.when(~F.col("_invalid") & (F.col("_duplicate_rank") > 1), 1).otherwise(0)
        ).alias("duplicate_rows"),
        F.sum(
            F.when(~F.col("_invalid") & (F.col("_duplicate_rank") == 1), 1).otherwise(0)
        ).alias("rows_written"),
        *[
            F.sum(F.col(f"_q_{flag}").cast("long")).alias(flag)
            for flag in _QUALITY_FLAGS
        ],
    ]
    try:
        aggregate_rows = (
            cached.groupBy("source_file").agg(*aggregate_expressions).collect()
        )
        for row in aggregate_rows:
            values = row.asDict()
            source_file = str(values["source_file"])
            file_invalid = int(values["invalid_rows"] or 0)
            file_duplicates = int(values["duplicate_rows"] or 0)
            issue_counts = {
                flag: int(values.get(flag) or 0)
                for flag in _QUALITY_FLAGS
                if int(values.get(flag) or 0) > 0
            }
            if file_duplicates:
                issue_counts["duplicate_symbol_date"] = file_duplicates
            results[source_file] = SilverBatchResult(
                rows_processed=int(values["rows_processed"] or 0),
                rows_written=int(values["rows_written"] or 0),
                invalid_rows=file_invalid,
                duplicate_rows=file_duplicates,
                issue_counts=dict(sorted(issue_counts.items())),
            )

        if any(result.rows_written for result in results.values()):
            temporary_root = files[0].output_path.parent.parent / (
                f".silver-batch-{uuid4().hex}"
            )
            temporary_root.parent.mkdir(parents=True, exist_ok=True)
            try:
                (
                    cached.filter(~F.col("_invalid") & (F.col("_duplicate_rank") == 1))
                    .select(*_SILVER_COLUMNS, "_batch_file_id")
                    .write.mode("errorifexists")
                    .option("maxRecordsPerFile", max_records_per_file)
                    .partitionBy("_batch_file_id")
                    .parquet(str(temporary_root))
                )
                for index, file in enumerate(files):
                    result = results[file.source_file]
                    if not result.rows_written:
                        continue
                    partition = temporary_root / f"_batch_file_id=file_{index:04d}"
                    file.output_path.parent.mkdir(parents=True, exist_ok=True)
                    if file.output_path.exists():
                        shutil.rmtree(file.output_path)
                    partition.replace(file.output_path)
            finally:
                if temporary_root.exists():
                    shutil.rmtree(temporary_root)
    finally:
        cached.unpersist()

    return results
