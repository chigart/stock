"""Integrity validation for game-ready Gold Parquet files."""

import hashlib
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from threading import RLock

import pyarrow as pa
import pyarrow.parquet as pq

_CHECKSUM_CACHE_LOCK = RLock()


def verify_dataset_file(
    path: Path,
    entry: Mapping[str, object],
    expected_schema: pa.Schema,
    file_identity: tuple[int, int, int, int, int],
) -> pq.ParquetFile:
    """Verify cached file bytes plus Parquet schema and manifest row count."""
    expected_checksum = entry.get("sha256")
    if (
        not isinstance(expected_checksum, str)
        or len(expected_checksum) != 64
        or any(character not in "0123456789abcdef" for character in expected_checksum)
    ):
        raise ValueError("Gold dataset entry has an invalid SHA-256 checksum")
    with _CHECKSUM_CACHE_LOCK:
        _verify_dataset_checksum_cached(
            str(path),
            expected_checksum,
            file_identity,
        )

    try:
        parquet_file = pq.ParquetFile(path)
    except (OSError, pa.ArrowException) as error:
        raise ValueError(f"Cannot open Gold Parquet dataset {path}: {error}") from error
    if not parquet_file.schema_arrow.equals(expected_schema, check_metadata=False):
        raise ValueError(f"Gold game_daily_bars schema mismatch: {path}")
    expected_rows = entry.get("rows_written")
    if (
        not isinstance(expected_rows, int)
        or expected_rows < 0
        or parquet_file.metadata.num_rows != expected_rows
    ):
        raise ValueError(f"Gold dataset row count mismatch: {path}")
    return parquet_file


@lru_cache(maxsize=4)
def _verify_dataset_checksum_cached(
    dataset_file: str,
    expected_checksum: str,
    file_identity: tuple[int, int, int, int, int],
) -> None:
    path = Path(dataset_file)
    digest = hashlib.sha256()
    try:
        with path.open("rb") as dataset_file_handle:
            while chunk := dataset_file_handle.read(1024 * 1024):
                digest.update(chunk)
    except OSError as error:
        raise ValueError(f"Cannot read Gold dataset {path}: {error}") from error
    if digest.hexdigest() != expected_checksum:
        raise ValueError(f"Gold dataset checksum mismatch: {path}")
