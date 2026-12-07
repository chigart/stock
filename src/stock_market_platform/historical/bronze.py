"""Bounded and replay-safe CSV-to-Bronze Parquet ingestion."""

import csv
import hashlib
import logging
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from stock_market_platform.historical.lake import (
    DATASET_VERSION,
    file_fingerprint,
    layer_path,
    partition_value,
    read_layer_manifest,
    source_dataset,
    write_json_atomic,
)
from stock_market_platform.historical.models import (
    DatasetInventory,
    HistoricalLayerReport,
)

logger = logging.getLogger(__name__)
_BRONZE_SCHEMA_VERSION = "1"
_PROGRESS_LOG_INTERVAL = 100_000
_FILE_PROGRESS_INTERVAL = 25
_BRONZE_SCHEMA = pa.schema(
    [
        pa.field("source_dataset", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("source_row", pa.int64(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("dataset_version", pa.string(), nullable=False),
        pa.field("source_columns", pa.list_(pa.string()), nullable=False),
        pa.field("source_values", pa.list_(pa.string()), nullable=False),
    ],
    metadata={
        b"layer": b"bronze",
        b"schema_version": _BRONZE_SCHEMA_VERSION.encode(),
        b"record_policy": b"source CSV values preserved without business transforms",
    },
)


def _sample_row(source_file: str, source_row: int, fraction: float) -> bool:
    if fraction >= 1:
        return True
    identity = f"{source_file}:{source_row}".encode("utf-8")
    sample_value = int.from_bytes(
        hashlib.blake2b(identity, digest_size=8).digest(), "big"
    )
    return sample_value < int(fraction * (1 << 64))


def _iter_source_rows(path: Path) -> Iterator[tuple[tuple[str, ...], tuple[str, ...]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        columns = tuple(next(reader, ()))
        for row in reader:
            yield columns, tuple(row)


def _symbol_column(columns: tuple[str, ...]) -> int | None:
    for index, column in enumerate(columns):
        normalized = "".join(
            character for character in column.casefold() if character.isalnum()
        )
        if normalized == "ticker":
            return index
    return None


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
        / f"source={artifact_fingerprint[:16]}.parquet"
    )


def _source_records(
    inventory: DatasetInventory,
    relative_path: str,
    category: str,
    initial_symbol: str,
    ingested_at: datetime,
    fraction: float,
) -> Iterator[dict[str, object]]:
    source_path = Path(inventory.root) / relative_path
    source_dataset_name = source_dataset(category)
    for source_row, (columns, values) in enumerate(
        _iter_source_rows(source_path), start=2
    ):
        if not _sample_row(relative_path, source_row, fraction):
            continue
        ticker_index = _symbol_column(columns)
        symbol = initial_symbol
        if ticker_index is not None and ticker_index < len(values):
            symbol = values[ticker_index].strip().upper() or initial_symbol
        yield {
            "source_dataset": source_dataset_name,
            "source_file": relative_path,
            "symbol": symbol,
            "category": category,
            "source_row": source_row,
            "ingested_at": ingested_at,
            "dataset_version": DATASET_VERSION,
            "source_columns": list(columns),
            "source_values": list(values),
        }


class BronzeParquetIngestor:
    """Write source-level CSV records to immutable Parquet files."""

    def __init__(
        self,
        *,
        root: Path | None = None,
        batch_size: int = 10_000,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        self._root = layer_path("bronze", root)
        self._batch_size = batch_size

    def ingest(
        self,
        inventory: DatasetInventory,
        *,
        sample_fraction: float = 1.0,
    ) -> HistoricalLayerReport:
        if not 0 < sample_fraction <= 1:
            raise ValueError("sample_fraction must be greater than zero and at most one")
        manifest_path = self._root / "manifest.json"
        manifest = read_layer_manifest(manifest_path, "bronze")
        manifest["schema"] = [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in _BRONZE_SCHEMA
        ]
        files = manifest["files"]
        if not isinstance(files, dict):
            raise ValueError(f"Invalid Bronze file manifest: {manifest_path}")

        files_processed = files_skipped = rows_processed = rows_written = 0
        ingested_at = datetime.now(timezone.utc)
        total_files = len(inventory.files)
        logger.info(
            "Starting Bronze ingestion: files=%d sample_fraction=%s batch_size=%d",
            total_files,
            sample_fraction,
            self._batch_size,
            extra={
                "files": total_files,
                "sample_fraction": sample_fraction,
                "batch_size": self._batch_size,
            },
        )
        for file_index, file in enumerate(inventory.files, start=1):
            if (
                file_index > 1
                and (file_index - 1) % _FILE_PROGRESS_INTERVAL == 0
            ):
                logger.info(
                    "Bronze progress: files_completed=%d/%d files_processed=%d files_skipped=%d",
                    file_index - 1,
                    total_files,
                    files_processed,
                    files_skipped,
                )
            source_path = Path(inventory.root) / file.relative_path
            fingerprint = file_fingerprint(source_path)
            artifact_fingerprint = hashlib.sha256(
                (
                    f"{fingerprint}:{sample_fraction}:"
                    f"{_BRONZE_SCHEMA_VERSION}:{DATASET_VERSION}"
                ).encode("utf-8")
            ).hexdigest()
            relative_output = _output_path(
                self._root,
                category=file.category,
                symbol=file.symbol,
                artifact_fingerprint=artifact_fingerprint,
            )
            previous = files.get(file.relative_path)
            if (
                isinstance(previous, dict)
                and previous.get("status") == "complete"
                and previous.get("file_fingerprint") == fingerprint
                and previous.get("artifact_fingerprint") == artifact_fingerprint
                and previous.get("sample_fraction") == sample_fraction
                and previous.get("schema_version") == _BRONZE_SCHEMA_VERSION
                and previous.get("dataset_version") == DATASET_VERSION
                and relative_output.is_file()
            ):
                files_skipped += 1
                continue

            files_processed += 1
            relative_output.parent.mkdir(parents=True, exist_ok=True)
            file_rows = file_rows_processed = 0
            next_progress_log = _PROGRESS_LOG_INTERVAL
            pending: list[dict[str, object]] = []
            with TemporaryDirectory(
                prefix=".bronze-", dir=relative_output.parent
            ) as temporary_directory:
                temporary_path = Path(temporary_directory) / relative_output.name
                writer: pq.ParquetWriter | None = None
                try:
                    for record in _source_records(
                        inventory,
                        file.relative_path,
                        file.category,
                        file.symbol,
                        ingested_at,
                        sample_fraction,
                    ):
                        rows_processed += 1
                        file_rows_processed += 1
                        pending.append(record)
                        if len(pending) >= self._batch_size:
                            if writer is None:
                                writer = pq.ParquetWriter(
                                    temporary_path, _BRONZE_SCHEMA, compression="zstd"
                                )
                            writer.write_table(
                                pa.Table.from_pylist(pending, schema=_BRONZE_SCHEMA)
                            )
                            file_rows += len(pending)
                            if file_rows_processed >= next_progress_log:
                                logger.info(
                                    "Bronze file progress: %s selected_rows=%d rows_written=%d",
                                    file.relative_path,
                                    file_rows_processed,
                                    file_rows,
                                )
                                next_progress_log = (
                                    file_rows_processed + _PROGRESS_LOG_INTERVAL
                                )
                            pending.clear()
                    if pending:
                        if writer is None:
                            writer = pq.ParquetWriter(
                                temporary_path, _BRONZE_SCHEMA, compression="zstd"
                            )
                        writer.write_table(
                            pa.Table.from_pylist(pending, schema=_BRONZE_SCHEMA)
                        )
                        file_rows += len(pending)
                        if file_rows_processed >= next_progress_log:
                            logger.info(
                                "Bronze file progress: %s selected_rows=%d rows_written=%d",
                                file.relative_path,
                                file_rows_processed,
                                file_rows,
                            )
                    if writer is None:
                        writer = pq.ParquetWriter(
                            temporary_path, _BRONZE_SCHEMA, compression="zstd"
                        )
                    writer.close()
                    writer = None
                    temporary_path.replace(relative_output)
                finally:
                    if writer is not None:
                        writer.close()

            rows_written += file_rows
            files[file.relative_path] = {
                "status": "complete",
                "source_dataset": source_dataset(file.category),
                "category": file.category,
                "symbol": file.symbol,
                "file_fingerprint": fingerprint,
                "artifact_fingerprint": artifact_fingerprint,
                "source_size_bytes": file.size_bytes,
                "source_rows": file.row_count,
                "rows_written": file_rows,
                "sample_fraction": sample_fraction,
                "dataset_version": DATASET_VERSION,
                "schema_version": _BRONZE_SCHEMA_VERSION,
                "source_columns": list(file.columns),
                "output_file": relative_output.relative_to(self._root).as_posix(),
                "ingested_at": ingested_at.isoformat(),
            }
            write_json_atomic(manifest_path, manifest)

        report = HistoricalLayerReport(
            layer="bronze",
            files_processed=files_processed,
            files_skipped=files_skipped,
            rows_processed=rows_processed,
            rows_written=rows_written,
        )
        logger.info(
            "Bronze ingestion finished: files_processed=%d files_skipped=%d rows_processed=%d rows_written=%d",
            report.files_processed,
            report.files_skipped,
            report.rows_processed,
            report.rows_written,
            extra={"report": report.model_dump()},
        )
        return report


def bronze_files(root: Path | None = None) -> tuple[tuple[str, dict[str, object]], ...]:
    """Return completed Bronze file entries in deterministic source order."""
    manifest_path = layer_path("bronze", root) / "manifest.json"
    manifest = read_layer_manifest(manifest_path, "bronze")
    files = manifest["files"]
    if not isinstance(files, dict):
        raise ValueError(f"Invalid Bronze file manifest: {manifest_path}")
    return tuple(
        (relative_path, entry)
        for relative_path, entry in sorted(files.items())
        if isinstance(relative_path, str)
        and isinstance(entry, dict)
        and entry.get("status") == "complete"
    )


def load_bronze_rows(path: Path) -> Iterator[dict[str, object]]:
    """Stream source records from one Bronze file."""
    for batch in pq.ParquetFile(path).iter_batches(batch_size=10_000):
        yield from batch.to_pylist()
