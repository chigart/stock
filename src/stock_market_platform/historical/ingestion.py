"""Bounded, resumable ingestion of normalized daily bars into ClickHouse."""

import hashlib
import logging
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from stock_market_platform.clickhouse.schema import QueryResult
from stock_market_platform.historical.models import (
    DatasetFileInventory,
    DatasetInventory,
    HistoricalDailyBar,
    HistoricalIngestionFileStatus,
    HistoricalIngestionReport,
)
from stock_market_platform.historical.normalization import iter_normalized_records

_BAR_TABLE = "historical_daily_bars_yearly"
_CHECKPOINT_TABLE = "historical_ingestion_checkpoints"
_BAR_COLUMNS = (
    "dataset_root",
    "source_file",
    "source_row",
    "trade_date",
    "symbol",
    "category",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "adjusted_close",
)
_CHECKPOINT_COLUMNS = (
    "dataset_root",
    "source_file",
    "file_fingerprint",
    "last_source_row",
    "completed",
    "updated_at",
)
logger = logging.getLogger(__name__)
_PROGRESS_LOG_INTERVAL = 100_000
_FILE_PROGRESS_INTERVAL = 25


class _HistoricalClickHouseQueryClient(Protocol):
    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult: ...


class _HistoricalClickHouseClient(_HistoricalClickHouseQueryClient, Protocol):
    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[object]],
        column_names: Sequence[str],
    ) -> None: ...


def _file_fingerprint(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _bar_row(dataset_root: str, bar: HistoricalDailyBar) -> tuple[object, ...]:
    return (
        dataset_root,
        bar.source_file,
        bar.source_row,
        bar.trade_date,
        bar.symbol,
        bar.category,
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        bar.volume,
        bar.adjusted_close,
    )


def _file_inventory(
    inventory: DatasetInventory, file: DatasetFileInventory
) -> DatasetInventory:
    return DatasetInventory(root=inventory.root, files=(file,))


class HistoricalClickHouseIngestor:
    """Insert valid normalized bars in bounded, restart-safe batches."""

    def __init__(
        self,
        client: _HistoricalClickHouseClient,
        *,
        batch_size: int = 1000,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        self._client = client
        self._batch_size = batch_size

    def _checkpoint(
        self, dataset_root: str, source_file: str
    ) -> tuple[str, int, bool] | None:
        result = self._client.query(
            f"""
            SELECT file_fingerprint, last_source_row, completed
            FROM {_CHECKPOINT_TABLE} FINAL
            WHERE dataset_root = {{dataset_root:String}}
              AND source_file = {{source_file:String}}
            LIMIT 1
            """,
            parameters={"dataset_root": dataset_root, "source_file": source_file},
        )
        if not result.result_set:
            return None
        fingerprint, last_source_row, completed = result.result_set[0]
        if isinstance(fingerprint, bytes):
            try:
                fingerprint = fingerprint.decode("ascii")
            except UnicodeDecodeError as error:
                raise RuntimeError(
                    f"ClickHouse returned an invalid checkpoint for {source_file}"
                ) from error
        if (
            not isinstance(fingerprint, str)
            or type(last_source_row) is not int
            or type(completed) not in (bool, int)
        ):
            raise RuntimeError(
                f"ClickHouse returned an invalid checkpoint for {source_file}"
            )
        return fingerprint, last_source_row, bool(completed)

    def _save_checkpoint(
        self,
        *,
        dataset_root: str,
        source_file: str,
        fingerprint: str,
        last_source_row: int,
        completed: bool,
    ) -> None:
        self._client.insert(
            _CHECKPOINT_TABLE,
            [
                (
                    dataset_root,
                    source_file,
                    fingerprint,
                    last_source_row,
                    completed,
                    datetime.now(timezone.utc),
                )
            ],
            _CHECKPOINT_COLUMNS,
        )

    def _insert_batch(
        self,
        dataset_root: str,
        bars: Sequence[HistoricalDailyBar],
    ) -> None:
        self._client.insert(
            _BAR_TABLE,
            [_bar_row(dataset_root, bar) for bar in bars],
            _BAR_COLUMNS,
        )

    def ingest(self, inventory: DatasetInventory) -> HistoricalIngestionReport:
        dataset_root = str(Path(inventory.root).resolve())
        issue_counts: Counter[str] = Counter()
        files_processed = 0
        files_skipped = 0
        rows_processed = 0
        rows_inserted = 0
        invalid_rows = 0
        file_errors = 0
        batches_inserted = 0

        logger.info(
            "Starting historical ClickHouse ingestion",
            extra={"files": len(inventory.files), "batch_size": self._batch_size},
        )
        for file_index, file in enumerate(inventory.files, start=1):
            if (
                file_index > 1
                and (file_index - 1) % _FILE_PROGRESS_INTERVAL == 0
            ):
                logger.info(
                    "Historical ClickHouse ingestion progress: files_completed=%d/%d files_processed=%d files_skipped=%d rows_processed=%d",
                    file_index - 1,
                    len(inventory.files),
                    files_processed,
                    files_skipped,
                    rows_processed,
                )
            path = Path(inventory.root) / file.relative_path
            fingerprint = _file_fingerprint(path)
            checkpoint = self._checkpoint(dataset_root, file.relative_path)
            if (
                checkpoint is not None
                and checkpoint[0] == fingerprint
                and checkpoint[2]
            ):
                files_skipped += 1
                continue

            files_processed += 1
            last_source_row = (
                checkpoint[1]
                if checkpoint is not None and checkpoint[0] == fingerprint
                else 1
            )
            first_invalid_source_row: int | None = None
            pending: list[HistoricalDailyBar] = []
            file_failed = False
            file_rows_processed = 0
            next_progress_log = _PROGRESS_LOG_INTERVAL
            for result in iter_normalized_records(_file_inventory(inventory, file)):
                if result.source_row is None:
                    file_errors += 1
                    file_failed = True
                    for issue in result.issues:
                        issue_counts[issue.code] += 1
                    continue
                if result.source_row <= last_source_row:
                    continue

                rows_processed += 1
                file_rows_processed += 1
                last_source_row = result.source_row
                if file_rows_processed >= next_progress_log:
                    logger.info(
                        "ClickHouse ingestion file progress: %s rows_processed=%d",
                        file.relative_path,
                        file_rows_processed,
                    )
                    next_progress_log += _PROGRESS_LOG_INTERVAL
                if result.bar is None:
                    invalid_rows += 1
                    if first_invalid_source_row is None:
                        first_invalid_source_row = result.source_row
                    for issue in result.issues:
                        issue_counts[issue.code] += 1
                else:
                    pending.append(result.bar)

                if len(pending) >= self._batch_size:
                    self._insert_batch(dataset_root, pending)
                    rows_inserted += len(pending)
                    batches_inserted += 1
                    pending.clear()
                    self._save_checkpoint(
                        dataset_root=dataset_root,
                        source_file=file.relative_path,
                        fingerprint=fingerprint,
                        last_source_row=(
                            min(last_source_row, first_invalid_source_row - 1)
                            if first_invalid_source_row is not None
                            else last_source_row
                        ),
                        completed=False,
                    )

            if not file_failed:
                if pending:
                    self._insert_batch(dataset_root, pending)
                    rows_inserted += len(pending)
                    batches_inserted += 1
                self._save_checkpoint(
                    dataset_root=dataset_root,
                    source_file=file.relative_path,
                    fingerprint=fingerprint,
                    last_source_row=(
                        min(last_source_row, first_invalid_source_row - 1)
                        if first_invalid_source_row is not None
                        else last_source_row
                    ),
                    completed=first_invalid_source_row is None,
                )

        report = HistoricalIngestionReport(
            files_processed=files_processed,
            files_skipped=files_skipped,
            rows_processed=rows_processed,
            rows_inserted=rows_inserted,
            invalid_rows=invalid_rows,
            file_errors=file_errors,
            batches_inserted=batches_inserted,
            issue_counts=dict(sorted(issue_counts.items())),
        )
        logger.info(
            "Historical ClickHouse ingestion finished: files_processed=%d files_skipped=%d rows_processed=%d rows_inserted=%d",
            report.files_processed,
            report.files_skipped,
            report.rows_processed,
            report.rows_inserted,
            extra={"report": report.model_dump(mode="json")},
        )
        return report


def get_ingestion_status(
    client: _HistoricalClickHouseQueryClient,
    *,
    dataset_root: str | None = None,
) -> tuple[HistoricalIngestionFileStatus, ...]:
    """Return the latest durable checkpoint for each source file."""
    query = f"""
        SELECT dataset_root, source_file, file_fingerprint, last_source_row,
               completed, updated_at
        FROM {_CHECKPOINT_TABLE} FINAL
    """
    parameters = None
    if dataset_root is not None:
        query += " WHERE dataset_root = {dataset_root:String}"
        parameters = {"dataset_root": dataset_root}
    query += " ORDER BY dataset_root, source_file"
    result = client.query(query, parameters=parameters)
    statuses = []
    for row in result.result_set:
        if len(row) != 6:
            raise RuntimeError("ClickHouse returned an invalid ingestion status")
        (
            row_dataset_root,
            row_source_file,
            fingerprint,
            last_source_row,
            completed,
            updated_at,
        ) = row
        if not isinstance(row_dataset_root, str) or not isinstance(
            row_source_file, str
        ):
            raise RuntimeError("ClickHouse returned an invalid ingestion status")
        if isinstance(fingerprint, bytes):
            try:
                fingerprint = fingerprint.decode("ascii")
            except UnicodeDecodeError as error:
                raise RuntimeError(
                    "ClickHouse returned an invalid ingestion status"
                ) from error
        if (
            not isinstance(fingerprint, str)
            or type(last_source_row) is not int
            or type(completed) not in (bool, int)
            or completed not in (False, True, 0, 1)
            or not isinstance(updated_at, datetime)
        ):
            raise RuntimeError("ClickHouse returned an invalid ingestion status")
        try:
            statuses.append(
                HistoricalIngestionFileStatus(
                    dataset_root=row_dataset_root,
                    source_file=row_source_file,
                    file_fingerprint=fingerprint,
                    last_source_row=last_source_row,
                    completed=bool(completed),
                    updated_at=updated_at,
                )
            )
        except (TypeError, ValueError) as error:
            raise RuntimeError("ClickHouse returned an invalid ingestion status") from error
    return tuple(statuses)
