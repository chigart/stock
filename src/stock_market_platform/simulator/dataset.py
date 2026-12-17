"""Validated, bounded-memory access to Gold game-ready daily bars."""

import json
from bisect import bisect_left
from collections.abc import Mapping
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path
from threading import RLock
from types import MappingProxyType

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from stock_market_platform.simulator.gold_validation import verify_dataset_file
from stock_market_platform.simulator.models import (
    DailyBar,
    DatasetInspection,
    Instrument,
    InstrumentCoverage,
)

GOLD_MANIFEST_VERSION = 1
GOLD_SCHEMA_VERSION = "1.0"
PRE_SESSION_LOOKBACK_DAYS = 30
_DATASET_CACHE_LOCK = RLock()
_MARKET_DATA_SCAN_BATCH_SIZE = 4_096
_EXPECTED_SCHEMA = pa.schema(
    [
        pa.field("trade_date", pa.date32(), nullable=False),
        pa.field("instrument_key", pa.string(), nullable=False),
        pa.field("source_dataset", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("open", pa.decimal256(76, 38), nullable=False),
        pa.field("high", pa.decimal256(76, 38), nullable=False),
        pa.field("low", pa.decimal256(76, 38), nullable=False),
        pa.field("close", pa.decimal256(76, 38), nullable=False),
        pa.field("adjusted_close", pa.decimal256(76, 38), nullable=True),
        pa.field("volume", pa.decimal128(38, 0), nullable=False),
    ],
    metadata=None,
)


def pre_session_history_start(start_date: date) -> date:
    """Return the earliest date loaded for pre-session price context."""
    return start_date - timedelta(
        days=min(PRE_SESSION_LOOKBACK_DAYS, (start_date - date.min).days)
    )


class HistoricalMarketData:
    """Read-only market bars indexed by instrument and observed session date."""

    def __init__(
        self,
        instruments: Mapping[str, Instrument],
        bars_by_date: Mapping[date, Mapping[str, DailyBar]],
        sessions: tuple[date, ...],
    ) -> None:
        self.instruments = MappingProxyType(dict(instruments))
        self.sessions = sessions
        self._bars_by_date = MappingProxyType(
            {
                trade_date: MappingProxyType(dict(session_bars))
                for trade_date, session_bars in bars_by_date.items()
            }
        )

    def bar_for(self, instrument_key: str, trade_date: date) -> DailyBar | None:
        return self._bars_by_date.get(trade_date, {}).get(instrument_key)

    def bars_on(self, trade_date: date) -> Mapping[str, DailyBar]:
        return self._bars_by_date.get(trade_date, MappingProxyType({}))


def _read_manifest(gold_root: Path) -> dict[str, object]:
    manifest_path = gold_root / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"Cannot read Gold manifest {manifest_path}: {error}") from error
    if not isinstance(manifest, dict):
        raise ValueError(f"Invalid Gold manifest: {manifest_path}")
    if manifest.get("manifest_version") != GOLD_MANIFEST_VERSION:
        raise ValueError("Unsupported Gold manifest version")
    if manifest.get("schema_version") != GOLD_SCHEMA_VERSION:
        raise ValueError("Unsupported Gold schema version")
    entries = manifest.get("datasets")
    if not isinstance(entries, list):
        raise ValueError("Gold manifest datasets must be a list")
    return manifest


def _select_entry(
    manifest: Mapping[str, object],
    dataset_path: str | None,
) -> Mapping[str, object]:
    entries = manifest["datasets"]
    assert isinstance(entries, list)
    candidates = [
        entry
        for entry in entries
        if isinstance(entry, dict)
        and entry.get("dataset") == "game_daily_bars"
        and entry.get("schema_version") == GOLD_SCHEMA_VERSION
    ]
    if dataset_path is not None:
        candidates = [
            entry
            for entry in candidates
            if entry.get("relative_path") == dataset_path
        ]
    if len(candidates) != 1:
        if not candidates:
            raise ValueError("Gold manifest has no matching game_daily_bars product")
        raise ValueError(
            "Gold manifest has multiple game_daily_bars products; "
            "select one with dataset_path"
        )
    return candidates[0]


def _resolve_dataset_path(gold_root: Path, relative_path: object) -> Path:
    if not isinstance(relative_path, str) or not relative_path:
        raise ValueError("Gold dataset entry has an invalid relative_path")
    path = Path(relative_path)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("Gold dataset relative_path must stay under the Gold root")
    root = gold_root.resolve()
    resolved = (root / path).resolve()
    try:
        resolved.relative_to(root)
    except ValueError as error:
        raise ValueError("Gold dataset path escapes the Gold root") from error
    return resolved


def _dataset_cache_identity(path: Path) -> tuple[int, int, int, int, int]:
    stat = path.stat()
    return (
        stat.st_dev,
        stat.st_ino,
        stat.st_size,
        stat.st_mtime_ns,
        stat.st_ctime_ns,
    )


def load_gold_market_data(
    gold_root: Path,
    *,
    instrument_keys: tuple[str, ...],
    start_date: date,
    end_date: date,
    history_start_date: date | None = None,
    dataset_path: str | None = None,
    allow_missing_coverage: bool = False,
) -> HistoricalMarketData:
    """Validate a Gold export and load selected bars without buffering the file."""
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")
    history_start_date = history_start_date or start_date
    if history_start_date > start_date:
        raise ValueError("history_start_date must be on or before start_date")
    if not instrument_keys or any(not key for key in instrument_keys):
        raise ValueError("instrument_keys must contain non-empty values")
    if len(set(instrument_keys)) != len(instrument_keys):
        raise ValueError("instrument_keys must be unique")

    resolved_root = gold_root.expanduser().resolve()
    manifest = _read_manifest(resolved_root)
    entry = _select_entry(manifest, dataset_path)
    path = _resolve_dataset_path(resolved_root, entry.get("relative_path"))
    checksum = entry.get("sha256")
    rows_written = entry.get("rows_written")
    if not isinstance(checksum, str) or not isinstance(rows_written, int):
        raise ValueError("Gold dataset entry has invalid file metadata")
    with _DATASET_CACHE_LOCK:
        return _load_gold_market_data_cached(
            str(path),
            instrument_keys,
            start_date,
            end_date,
            history_start_date,
            checksum,
            rows_written,
            allow_missing_coverage,
            _dataset_cache_identity(path),
        )


def rank_gold_instruments_by_volume(
    gold_root: Path,
    *,
    instrument_keys: tuple[str, ...],
    start_date: date,
    end_date: date,
    dataset_path: str | None = None,
) -> tuple[str, ...]:
    """Rank instruments by observed share volume within a date range."""
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")
    if not instrument_keys or any(not key for key in instrument_keys):
        raise ValueError("instrument_keys must contain non-empty values")
    if len(set(instrument_keys)) != len(instrument_keys):
        raise ValueError("instrument_keys must be unique")

    resolved_root = gold_root.expanduser().resolve()
    manifest = _read_manifest(resolved_root)
    entry = _select_entry(manifest, dataset_path)
    path = _resolve_dataset_path(resolved_root, entry.get("relative_path"))
    verify_dataset_file(
        path,
        entry,
        _EXPECTED_SCHEMA,
        _dataset_cache_identity(path),
    )
    scanner = ds.dataset(path, format="parquet").scanner(
        columns=["trade_date", "instrument_key", "volume"],
        filter=(ds.field("trade_date") >= start_date)
        & (ds.field("trade_date") <= end_date),
        batch_size=_MARKET_DATA_SCAN_BATCH_SIZE,
        use_threads=False,
    )
    requested = set(instrument_keys)
    volumes: dict[str, int] = {}
    for batch in scanner.to_batches():
        volume_table = pa.table(
            {
                "instrument_key": batch["instrument_key"],
                "volume": pc.cast(batch["volume"], pa.decimal256(76, 0)),
            }
        )
        batch_volumes = volume_table.group_by(
            "instrument_key",
            use_threads=False,
        ).aggregate([("volume", "sum")])
        for key, volume in zip(
            batch_volumes["instrument_key"].to_pylist(),
            batch_volumes["volume_sum"].to_pylist(),
        ):
            if key in requested:
                volumes[key] = volumes.get(key, 0) + int(volume)
    return tuple(sorted(volumes, key=lambda key: (-volumes[key], key)))


def _market_data_row_groups(
    parquet_file: pq.ParquetFile,
    instrument_keys: tuple[str, ...],
    start_date: date,
    end_date: date,
) -> tuple[int, ...]:
    requested_keys = tuple(sorted(instrument_keys))
    key_column = parquet_file.schema_arrow.get_field_index("instrument_key")
    date_column = parquet_file.schema_arrow.get_field_index("trade_date")
    row_groups: list[int] = []
    for index in range(parquet_file.metadata.num_row_groups):
        group = parquet_file.metadata.row_group(index)
        key_stats = group.column(key_column).statistics
        if key_stats is not None and key_stats.has_min_max:
            position = bisect_left(requested_keys, key_stats.min)
            if (
                position == len(requested_keys)
                or requested_keys[position] > key_stats.max
            ):
                continue
        date_stats = group.column(date_column).statistics
        if date_stats is not None and date_stats.has_min_max and (
            date_stats.max < start_date or date_stats.min > end_date
        ):
            continue
        row_groups.append(index)
    return tuple(row_groups)


# File identity changes invalidate the bounded cache after a dataset replacement.
@lru_cache(maxsize=1)
def _load_gold_market_data_cached(
    dataset_file: str,
    instrument_keys: tuple[str, ...],
    start_date: date,
    end_date: date,
    history_start_date: date,
    checksum: str,
    rows_written: int,
    allow_missing_coverage: bool,
    file_identity: tuple[int, int, int, int, int],
) -> HistoricalMarketData:
    path = Path(dataset_file)
    parquet_file = verify_dataset_file(
        path,
        {"sha256": checksum, "rows_written": rows_written},
        _EXPECTED_SCHEMA,
        file_identity,
    )
    requested = set(instrument_keys)
    row_groups = _market_data_row_groups(
        parquet_file,
        instrument_keys,
        history_start_date,
        end_date,
    )

    instruments: dict[str, Instrument] = {}
    bars_by_date: dict[date, dict[str, DailyBar]] = {}
    in_range_counts = dict.fromkeys(instrument_keys, 0)
    try:
        for batch in parquet_file.iter_batches(
            batch_size=_MARKET_DATA_SCAN_BATCH_SIZE,
            columns=_EXPECTED_SCHEMA.names,
            row_groups=row_groups,
            use_threads=False,
        ):
            for row in batch.to_pylist():
                key = row["instrument_key"]
                trade_date = row["trade_date"]
                if key not in requested or not history_start_date <= trade_date <= end_date:
                    continue
                instrument = Instrument(
                    instrument_key=key,
                    source_dataset=row["source_dataset"],
                    category=row["category"],
                    symbol=row["symbol"],
                )
                previous = instruments.setdefault(key, instrument)
                if previous != instrument:
                    raise ValueError(f"Inconsistent instrument metadata for {key}")
                adjusted_close = row["adjusted_close"]
                if adjusted_close is not None and adjusted_close <= 0:
                    raise ValueError(
                        f"Invalid adjusted_close for {key} on {trade_date}"
                    )
                bar = DailyBar(
                    trade_date=trade_date,
                    instrument_key=key,
                    open=row["open"],
                    high=row["high"],
                    low=row["low"],
                    close=row["close"],
                    volume=row["volume"],
                )
                session_bars = bars_by_date.setdefault(trade_date, {})
                if key in session_bars:
                    raise ValueError(
                        f"Ambiguous duplicate daily bars for {key} on {trade_date}"
                    )
                session_bars[key] = bar
                if start_date <= trade_date <= end_date:
                    in_range_counts[key] += 1
    except (OSError, pa.ArrowException) as error:
        raise ValueError(f"Cannot read Gold dataset {path}: {error}") from error

    missing_instruments = sorted(requested - instruments.keys())
    if missing_instruments and not allow_missing_coverage:
        raise ValueError(
            "Instruments are unavailable in the Gold dataset or requested range: "
            + ", ".join(missing_instruments)
        )
    without_coverage = sorted(
        key for key, count in in_range_counts.items() if count == 0
    )
    if without_coverage and not allow_missing_coverage:
        raise ValueError(
            "Instruments have no bars in the requested date range: "
            + ", ".join(without_coverage)
        )
    if allow_missing_coverage:
        instruments = {
            key: instrument
            for key, instrument in instruments.items()
            if in_range_counts[key] > 0
        }
    sessions = tuple(sorted(bars_by_date))
    if not sessions:
        raise ValueError("Gold dataset has no market sessions in the requested range")
    return HistoricalMarketData(instruments, bars_by_date, sessions)


def inspect_gold_dataset(
    gold_root: Path,
    *,
    dataset_path: str | None = None,
) -> DatasetInspection:
    """Validate a Gold export and summarize its sessions and instrument coverage."""
    resolved_root = gold_root.expanduser().resolve()
    manifest = _read_manifest(resolved_root)
    entry = _select_entry(manifest, dataset_path)
    path = _resolve_dataset_path(resolved_root, entry.get("relative_path"))
    checksum = entry.get("sha256")
    rows_written = entry.get("rows_written")
    if not isinstance(checksum, str) or not isinstance(rows_written, int):
        raise ValueError("Gold dataset entry has invalid file metadata")
    with _DATASET_CACHE_LOCK:
        return _inspect_gold_dataset_cached(
            str(path),
            str(entry["relative_path"]),
            checksum,
            rows_written,
            _dataset_cache_identity(path),
        )


@lru_cache(maxsize=2)
def _inspect_gold_dataset_cached(
    dataset_file: str,
    dataset_relative_path: str,
    checksum: str,
    rows_written: int,
    file_identity: tuple[int, int, int, int, int],
) -> DatasetInspection:
    path = Path(dataset_file)
    parquet_file = verify_dataset_file(
        path,
        {"sha256": checksum, "rows_written": rows_written},
        _EXPECTED_SCHEMA,
        file_identity,
    )
    instrument_metadata: dict[str, tuple[str, str, str]] = {}
    first_dates: dict[str, date] = {}
    last_dates: dict[str, date] = {}
    sessions: set[date] = set()
    for batch in parquet_file.iter_batches(
        batch_size=_MARKET_DATA_SCAN_BATCH_SIZE,
        columns=(
            "trade_date",
            "instrument_key",
            "source_dataset",
            "symbol",
            "category",
        ),
        use_threads=False,
    ):
        batch_sessions = (
            pa.Table.from_batches([batch])
            .group_by("trade_date", use_threads=False)
            .aggregate([])["trade_date"]
            .to_pylist()
        )
        if any(not isinstance(trade_date, date) for trade_date in batch_sessions):
            raise ValueError("Gold game_daily_bars row has invalid trade_date")
        sessions.update(batch_sessions)
        summary = pa.Table.from_batches([batch]).group_by(
            ("instrument_key", "source_dataset", "category", "symbol"),
            use_threads=False,
        ).aggregate(
            [
                ("trade_date", "min"),
                ("trade_date", "max"),
            ]
        )
        for row in summary.to_pylist():
            key = row["instrument_key"]
            metadata = (
                row["source_dataset"],
                row["category"],
                row["symbol"],
            )
            previous = instrument_metadata.setdefault(key, metadata)
            if previous != metadata:
                raise ValueError(f"Inconsistent instrument metadata for {key}")
            first_date = row["trade_date_min"]
            last_date = row["trade_date_max"]
            if not isinstance(first_date, date) or not isinstance(last_date, date):
                raise ValueError("Gold game_daily_bars row has invalid trade_date")
            first_dates[key] = min(first_dates.get(key, first_date), first_date)
            last_dates[key] = max(last_dates.get(key, last_date), last_date)
    if not sessions:
        raise ValueError("Gold game_daily_bars dataset is empty")
    return DatasetInspection(
        dataset_path=dataset_relative_path,
        rows=parquet_file.metadata.num_rows,
        first_session=min(sessions),
        last_session=max(sessions),
        session_count=len(sessions),
        instruments=tuple(
            InstrumentCoverage(
                instrument=Instrument(
                    instrument_key=key,
                    source_dataset=instrument_metadata[key][0],
                    category=instrument_metadata[key][1],
                    symbol=instrument_metadata[key][2],
                ),
                first_date=first_dates[key],
                last_date=last_dates[key],
            )
            for key in sorted(instrument_metadata)
        ),
    )
