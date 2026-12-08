"""Validated, bounded-memory access to Gold game-ready daily bars."""

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq

from stock_market_platform.simulator.models import (
    DailyBar,
    DatasetInspection,
    Instrument,
    InstrumentCoverage,
)

GOLD_MANIFEST_VERSION = 1
GOLD_SCHEMA_VERSION = "1.0"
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


class HistoricalMarketData:
    """Read-only market bars indexed by instrument and observed session date."""

    def __init__(
        self,
        instruments: Mapping[str, Instrument],
        bars: Mapping[tuple[str, date], DailyBar],
        sessions: tuple[date, ...],
    ) -> None:
        self.instruments = MappingProxyType(dict(instruments))
        self.sessions = sessions
        self._bars = MappingProxyType(dict(bars))
        bars_by_date: dict[date, dict[str, DailyBar]] = defaultdict(dict)
        for (instrument_key, trade_date), bar in bars.items():
            bars_by_date[trade_date][instrument_key] = bar
        self._bars_by_date = MappingProxyType(
            {
                trade_date: MappingProxyType(session_bars)
                for trade_date, session_bars in bars_by_date.items()
            }
        )

    def bar_for(self, instrument_key: str, trade_date: date) -> DailyBar | None:
        return self._bars.get((instrument_key, trade_date))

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


def _verify_dataset_file(
    path: Path,
    entry: Mapping[str, object],
) -> pq.ParquetFile:
    expected_checksum = entry.get("sha256")
    if (
        not isinstance(expected_checksum, str)
        or len(expected_checksum) != 64
        or any(character not in "0123456789abcdef" for character in expected_checksum)
    ):
        raise ValueError("Gold dataset entry has an invalid SHA-256 checksum")
    digest = hashlib.sha256()
    try:
        with path.open("rb") as dataset_file:
            while chunk := dataset_file.read(1024 * 1024):
                digest.update(chunk)
    except OSError as error:
        raise ValueError(f"Cannot read Gold dataset {path}: {error}") from error
    if digest.hexdigest() != expected_checksum:
        raise ValueError(f"Gold dataset checksum mismatch: {path}")

    try:
        parquet_file = pq.ParquetFile(path)
    except (OSError, pa.ArrowException) as error:
        raise ValueError(f"Cannot open Gold Parquet dataset {path}: {error}") from error
    if not parquet_file.schema_arrow.equals(_EXPECTED_SCHEMA, check_metadata=False):
        raise ValueError(f"Gold game_daily_bars schema mismatch: {path}")
    expected_rows = entry.get("rows_written")
    if (
        not isinstance(expected_rows, int)
        or expected_rows < 0
        or parquet_file.metadata.num_rows != expected_rows
    ):
        raise ValueError(f"Gold dataset row count mismatch: {path}")
    return parquet_file


def load_gold_market_data(
    gold_root: Path,
    *,
    instrument_keys: tuple[str, ...],
    start_date: date,
    end_date: date,
    dataset_path: str | None = None,
) -> HistoricalMarketData:
    """Validate a Gold export and load selected bars without buffering the file."""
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
    parquet_file = _verify_dataset_file(path, entry)
    requested = set(instrument_keys)
    instruments: dict[str, Instrument] = {}
    bars: dict[tuple[str, date], DailyBar] = {}
    in_range_counts = dict.fromkeys(instrument_keys, 0)
    for batch in parquet_file.iter_batches(
        batch_size=65_536,
        columns=_EXPECTED_SCHEMA.names,
        use_threads=True,
    ):
        for row in batch.to_pylist():
            key = row["instrument_key"]
            if key not in requested:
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
            trade_date = row["trade_date"]
            if not start_date <= trade_date <= end_date:
                continue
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
            bar_key = (key, trade_date)
            if bar_key in bars:
                raise ValueError(
                    f"Ambiguous duplicate daily bars for {key} on {trade_date}"
                )
            bars[bar_key] = bar
            in_range_counts[key] += 1

    missing_instruments = sorted(requested - instruments.keys())
    if missing_instruments:
        raise ValueError(
            "Instruments are unavailable in the Gold dataset: "
            + ", ".join(missing_instruments)
        )
    without_coverage = sorted(
        key for key, count in in_range_counts.items() if count == 0
    )
    if without_coverage:
        raise ValueError(
            "Instruments have no bars in the requested date range: "
            + ", ".join(without_coverage)
        )
    sessions = tuple(sorted({trade_date for _, trade_date in bars}))
    if not sessions:
        raise ValueError("Gold dataset has no market sessions in the requested range")
    return HistoricalMarketData(instruments, bars, sessions)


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
    parquet_file = _verify_dataset_file(path, entry)
    instruments: dict[str, Instrument] = {}
    first_dates: dict[str, date] = {}
    last_dates: dict[str, date] = {}
    sessions: set[date] = set()
    for batch in parquet_file.iter_batches(
        batch_size=65_536,
        columns=(
            "trade_date",
            "instrument_key",
            "source_dataset",
            "symbol",
            "category",
        ),
        use_threads=True,
    ):
        for row in batch.to_pylist():
            key = row["instrument_key"]
            trade_date = row["trade_date"]
            if not isinstance(trade_date, date):
                raise ValueError("Gold game_daily_bars row has invalid trade_date")
            instrument = Instrument(
                instrument_key=key,
                source_dataset=row["source_dataset"],
                category=row["category"],
                symbol=row["symbol"],
            )
            previous = instruments.setdefault(key, instrument)
            if previous != instrument:
                raise ValueError(f"Inconsistent instrument metadata for {key}")
            first_dates[key] = min(first_dates.get(key, trade_date), trade_date)
            last_dates[key] = max(last_dates.get(key, trade_date), trade_date)
            sessions.add(trade_date)
    if not sessions:
        raise ValueError("Gold game_daily_bars dataset is empty")
    return DatasetInspection(
        dataset_path=str(entry["relative_path"]),
        rows=parquet_file.metadata.num_rows,
        first_session=min(sessions),
        last_session=max(sessions),
        session_count=len(sessions),
        instruments=tuple(
            InstrumentCoverage(
                instrument=instruments[key],
                first_date=first_dates[key],
                last_date=last_dates[key],
            )
            for key in sorted(instruments)
        ),
    )
