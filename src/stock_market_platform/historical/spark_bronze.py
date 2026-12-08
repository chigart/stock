"""Replay-safe Spark distribution of raw CSV files into Bronze Parquet."""

import csv
import hashlib
import logging
import uuid
from collections.abc import Collection, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, BinaryIO, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from stock_market_platform.historical.bronze import (
    _BRONZE_SCHEMA,
    _BRONZE_SCHEMA_VERSION,
    _output_path,
    _sample_row,
)
from stock_market_platform.historical.lake import (
    DATASET_VERSION,
    file_fingerprint,
    layer_path,
    read_layer_manifest,
    source_dataset,
    write_json_atomic,
)
from stock_market_platform.historical.models import HistoricalLayerReport

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


class _Digest(Protocol):
    def update(self, data: bytes, /) -> None: ...


@dataclass(frozen=True)
class _BronzeWorkItem:
    raw_root: str
    bronze_root: str
    staging_root: str
    relative_path: str
    category: str
    initial_symbol: str
    sample_fraction: float
    batch_size: int
    ingested_at: str
    previous: dict[str, object] | None


@dataclass(frozen=True)
class _BronzeFileResult:
    relative_path: str
    category: str
    symbol: str
    file_fingerprint: str
    artifact_fingerprint: str
    source_rows: int
    rows_written: int
    source_columns: tuple[str, ...]
    temporary_path: str | None
    skipped: bool


class _HashingLines:
    def __init__(self, source: BinaryIO, digest: _Digest) -> None:
        self._source = source
        self._digest = digest
        self._first_line = True

    def __iter__(self) -> "_HashingLines":
        return self

    def __next__(self) -> str:
        line = self._source.readline()
        if not line:
            raise StopIteration
        self._digest.update(line)
        encoding = "utf-8-sig" if self._first_line else "utf-8"
        self._first_line = False
        return line.decode(encoding)


def _artifact_fingerprint(file_digest: str, sample_fraction: float) -> str:
    return hashlib.sha256(
        (
            f"{file_digest}:{sample_fraction}:"
            f"{_BRONZE_SCHEMA_VERSION}:{DATASET_VERSION}"
        ).encode("utf-8")
    ).hexdigest()


def _initial_symbol(source_path: Path, path_symbol: str) -> str:
    with source_path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        columns = tuple(next(reader, ()))
        ticker_index = next(
            (
                index
                for index, column in enumerate(columns)
                if "".join(
                    character
                    for character in column.casefold()
                    if character.isalnum()
                )
                == "ticker"
            ),
            None,
        )
        if ticker_index is None:
            return path_symbol
        symbol = path_symbol
        for values in reader:
            if (
                symbol == path_symbol
                and ticker_index < len(values)
                and values[ticker_index].strip()
            ):
                symbol = values[ticker_index].strip().upper()
        return symbol


def _existing_output(
    item: _BronzeWorkItem, file_digest: str
) -> _BronzeFileResult | None:
    previous = item.previous
    if not isinstance(previous, dict) or previous.get("status") != "complete":
        return None

    artifact_fingerprint = _artifact_fingerprint(file_digest, item.sample_fraction)
    symbol = previous.get("symbol")
    if not isinstance(symbol, str):
        return None
    output_path = _output_path(
        Path(item.bronze_root),
        category=item.category,
        symbol=symbol,
        artifact_fingerprint=artifact_fingerprint,
    )
    if (
        previous.get("file_fingerprint") != file_digest
        or previous.get("artifact_fingerprint") != artifact_fingerprint
        or previous.get("sample_fraction") != item.sample_fraction
        or previous.get("schema_version") != _BRONZE_SCHEMA_VERSION
        or previous.get("dataset_version") != DATASET_VERSION
        or previous.get("output_file")
        != output_path.relative_to(item.bronze_root).as_posix()
        or not output_path.is_file()
    ):
        return None
    return _BronzeFileResult(
        relative_path=item.relative_path,
        category=item.category,
        symbol=symbol,
        file_fingerprint=file_digest,
        artifact_fingerprint=artifact_fingerprint,
        source_rows=0,
        rows_written=0,
        source_columns=(),
        temporary_path=None,
        skipped=True,
    )


def _write_source_file(
    item: _BronzeWorkItem, file_digest: str | None
) -> _BronzeFileResult:
    source_path = Path(item.raw_root) / item.relative_path
    temporary_path = Path(item.staging_root) / f"{uuid.uuid4().hex}.parquet"
    digest = hashlib.sha256()
    ingested_at = datetime.fromisoformat(item.ingested_at)
    source_dataset_name = source_dataset(item.category)
    source_rows = rows_written = 0
    symbol = _initial_symbol(source_path, item.initial_symbol)
    writer: pq.ParquetWriter | None = None
    pending: list[dict[str, object]] = []
    completed = False

    try:
        with source_path.open("rb") as source:
            lines = _HashingLines(source, digest)
            reader = csv.reader(lines)
            columns = tuple(next(reader, ()))
            ticker_index = next(
                (
                    index
                    for index, column in enumerate(columns)
                    if "".join(
                        character
                        for character in column.casefold()
                        if character.isalnum()
                    )
                    == "ticker"
                ),
                None,
            )
            for source_row, values in enumerate(reader, start=2):
                source_rows += 1
                if not _sample_row(item.relative_path, source_row, item.sample_fraction):
                    continue
                row_symbol = symbol
                if ticker_index is not None and ticker_index < len(values):
                    row_symbol = values[ticker_index].strip().upper() or symbol
                pending.append(
                    {
                        "source_dataset": source_dataset_name,
                        "source_file": item.relative_path,
                        "symbol": row_symbol,
                        "category": item.category,
                        "source_row": source_row,
                        "ingested_at": ingested_at,
                        "dataset_version": DATASET_VERSION,
                        "source_columns": list(columns),
                        "source_values": values,
                    }
                )
                if len(pending) >= item.batch_size:
                    if writer is None:
                        writer = pq.ParquetWriter(
                            temporary_path, _BRONZE_SCHEMA, compression="zstd"
                        )
                    writer.write_table(
                        pa.Table.from_pylist(pending, schema=_BRONZE_SCHEMA)
                    )
                    rows_written += len(pending)
                    pending.clear()

        if pending:
            if writer is None:
                writer = pq.ParquetWriter(
                    temporary_path, _BRONZE_SCHEMA, compression="zstd"
                )
            writer.write_table(pa.Table.from_pylist(pending, schema=_BRONZE_SCHEMA))
            rows_written += len(pending)
        if writer is None:
            writer = pq.ParquetWriter(
                temporary_path, _BRONZE_SCHEMA, compression="zstd"
            )
        writer.close()
        writer = None
        completed = True
    finally:
        if writer is not None:
            writer.close()
        if not completed:
            temporary_path.unlink(missing_ok=True)

    fingerprint = file_digest or digest.hexdigest()
    return _BronzeFileResult(
        relative_path=item.relative_path,
        category=item.category,
        symbol=symbol,
        file_fingerprint=fingerprint,
        artifact_fingerprint=_artifact_fingerprint(fingerprint, item.sample_fraction),
        source_rows=source_rows,
        rows_written=rows_written,
        source_columns=columns,
        temporary_path=str(temporary_path),
        skipped=False,
    )


def _process_file(item: _BronzeWorkItem) -> _BronzeFileResult:
    previous = item.previous
    if isinstance(previous, dict) and previous.get("status") == "complete":
        fingerprint = file_fingerprint(Path(item.raw_root) / item.relative_path)
        existing = _existing_output(item, fingerprint)
        if existing is not None:
            return existing
        return _write_source_file(item, fingerprint)
    return _write_source_file(item, None)


def _process_partition(
    items: Iterable[_BronzeWorkItem],
) -> Iterator[_BronzeFileResult]:
    for item in items:
        yield _process_file(item)


class SparkBronzeIngestor:
    """Distribute independent raw CSV files across Spark tasks."""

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
        self._root = layer_path("bronze", root)
        self._batch_size = batch_size

    def ingest(
        self,
        raw_root: Path,
        *,
        categories: Collection[str] | None = None,
        symbols: Collection[str] | None = None,
        files: Collection[str] | None = None,
        sample_fraction: float = 1.0,
    ) -> HistoricalLayerReport:
        if not 0 < sample_fraction <= 1:
            raise ValueError("sample_fraction must be greater than zero and at most one")
        raw_root = raw_root.expanduser().resolve(strict=True)
        if not raw_root.is_dir():
            raise NotADirectoryError(raw_root)

        category_filter = {category.casefold() for category in categories or ()}
        symbol_filter = {symbol.upper() for symbol in symbols or ()}
        file_filter = {Path(file).as_posix() for file in files or ()}
        selected = tuple(
            (path, path.relative_to(raw_root).as_posix())
            for path in sorted(raw_root.rglob("*"))
            if path.is_file()
            and path.suffix.casefold() == ".csv"
            and (not category_filter or path.parent.name.casefold() in category_filter)
            and (not symbol_filter or path.stem.upper() in symbol_filter)
            and (
                not file_filter
                or path.relative_to(raw_root).as_posix() in file_filter
            )
        )
        if not selected:
            raise ValueError(f"No CSV files matched the selection under {raw_root}")

        self._root.mkdir(parents=True, exist_ok=True)
        manifest_path = self._root / "manifest.json"
        manifest = read_layer_manifest(manifest_path, "bronze")
        manifest["schema"] = [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in _BRONZE_SCHEMA
        ]
        manifest_files = manifest["files"]
        if not isinstance(manifest_files, dict):
            raise ValueError(f"Invalid Bronze file manifest: {manifest_path}")

        ingested_at = datetime.now(timezone.utc).isoformat()
        total_files = len(selected)
        logger.info(
            "Starting Spark Bronze ingestion: files=%d sample_fraction=%s",
            total_files,
            sample_fraction,
            extra={"files": total_files, "sample_fraction": sample_fraction},
        )

        files_processed = files_skipped = rows_processed = rows_written = 0
        with TemporaryDirectory(prefix=".bronze-", dir=self._root) as staging_root:
            work_items = [
                _BronzeWorkItem(
                    raw_root=str(raw_root),
                    bronze_root=str(self._root),
                    staging_root=staging_root,
                    relative_path=relative_path,
                    category=path.parent.name.casefold(),
                    initial_symbol=path.stem.upper(),
                    sample_fraction=sample_fraction,
                    batch_size=self._batch_size,
                    ingested_at=ingested_at,
                    previous=manifest_files.get(relative_path)
                    if isinstance(manifest_files.get(relative_path), dict)
                    else None,
                )
                for path, relative_path in selected
            ]
            partitions = min(
                len(work_items), max(self._spark.sparkContext.defaultParallelism, 1)
            )
            results = (
                self._spark.sparkContext.parallelize(work_items, partitions)
                .mapPartitions(_process_partition)
                .collect()
            )

            for result in sorted(results, key=lambda value: value.relative_path):
                if result.skipped:
                    files_skipped += 1
                    continue
                if result.temporary_path is None:
                    raise RuntimeError(
                        f"Spark Bronze output missing for {result.relative_path}"
                    )
                output_path = _output_path(
                    self._root,
                    category=result.category,
                    symbol=result.symbol,
                    artifact_fingerprint=result.artifact_fingerprint,
                )
                output_path.parent.mkdir(parents=True, exist_ok=True)
                Path(result.temporary_path).replace(output_path)
                files_processed += 1
                rows_processed += result.rows_written
                rows_written += result.rows_written
                manifest_files[result.relative_path] = {
                    "status": "complete",
                    "source_dataset": source_dataset(result.category),
                    "category": result.category,
                    "symbol": result.symbol,
                    "file_fingerprint": result.file_fingerprint,
                    "artifact_fingerprint": result.artifact_fingerprint,
                    "source_size_bytes": (
                        raw_root / result.relative_path
                    ).stat().st_size,
                    "source_rows": result.source_rows,
                    "rows_written": result.rows_written,
                    "sample_fraction": sample_fraction,
                    "dataset_version": DATASET_VERSION,
                    "schema_version": _BRONZE_SCHEMA_VERSION,
                    "source_columns": list(result.source_columns),
                    "output_file": output_path.relative_to(self._root).as_posix(),
                    "ingested_at": ingested_at,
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
            "Spark Bronze ingestion finished: files_processed=%d files_skipped=%d "
            "rows_processed=%d rows_written=%d",
            report.files_processed,
            report.files_skipped,
            report.rows_processed,
            report.rows_written,
            extra={"report": report.model_dump()},
        )
        return report
