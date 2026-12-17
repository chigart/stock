"""Compile checksummed game metadata from an exported Gold bars dataset."""

import hashlib
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from stock_market_platform.historical.lake import write_json_atomic
from stock_market_platform.simulator.game_catalog import (
    GAME_CATALOG_VERSION,
    GAME_PRESETS,
    MAX_QUICK_START_INSTRUMENTS,
    PrecompiledGameCatalog,
)
from stock_market_platform.simulator.models import (
    DatasetInspection,
    Instrument,
    InstrumentCoverage,
)


def _compile_game_catalog(
    parquet_path: Path,
    dataset_path: str,
    dataset_sha256: str,
) -> PrecompiledGameCatalog:
    parquet_file = pq.ParquetFile(parquet_path)
    instrument_rows: dict[str, tuple[str, str, str, date, date]] = {}
    period_volumes: dict[str, dict[str, int]] = {
        preset_id: {} for preset_id in GAME_PRESETS
    }
    session_dates: set[date] = set()

    for batch in parquet_file.iter_batches(
        batch_size=4_096,
        columns=[
            "trade_date",
            "instrument_key",
            "source_dataset",
            "symbol",
            "category",
            "volume",
        ],
        use_threads=False,
    ):
        for row in batch.to_pylist():
            trade_date = row["trade_date"]
            instrument_key = row["instrument_key"]
            session_dates.add(trade_date)
            metadata = instrument_rows.get(instrument_key)
            if metadata is None:
                instrument_rows[instrument_key] = (
                    row["source_dataset"],
                    row["symbol"],
                    row["category"],
                    trade_date,
                    trade_date,
                )
            else:
                if metadata[:3] != (
                    row["source_dataset"],
                    row["symbol"],
                    row["category"],
                ):
                    raise ValueError(
                        f"Inconsistent instrument metadata for {instrument_key}"
                    )
                instrument_rows[instrument_key] = (
                    metadata[0],
                    metadata[1],
                    metadata[2],
                    min(metadata[3], trade_date),
                    max(metadata[4], trade_date),
                )

            for preset_id, preset in GAME_PRESETS.items():
                if preset.start_date <= trade_date <= preset.end_date:
                    volumes = period_volumes[preset_id]
                    volumes[instrument_key] = (
                        volumes.get(instrument_key, 0) + int(row["volume"])
                    )

    inspection = None
    if session_dates:
        coverages = tuple(
            InstrumentCoverage(
                instrument=Instrument(
                    instrument_key=instrument_key,
                    source_dataset=metadata[0],
                    symbol=metadata[1],
                    category=metadata[2],
                ),
                first_date=metadata[3],
                last_date=metadata[4],
            )
            for instrument_key, metadata in sorted(instrument_rows.items())
        )
        inspection = DatasetInspection(
            dataset_path=dataset_path,
            rows=parquet_file.metadata.num_rows,
            first_session=min(session_dates),
            last_session=max(session_dates),
            session_count=len(session_dates),
            instruments=coverages,
        )

    rankings = {
        preset_id: tuple(
            sorted(volumes, key=lambda key: (-volumes[key], key))[
                :MAX_QUICK_START_INSTRUMENTS
            ]
        )
        for preset_id, volumes in period_volumes.items()
    }
    return PrecompiledGameCatalog(
        catalog_version=GAME_CATALOG_VERSION,
        dataset_path=dataset_path,
        dataset_sha256=dataset_sha256,
        dataset_rows=parquet_file.metadata.num_rows,
        inspection=inspection,
        preset_rankings=rankings,
    )


def write_game_catalog(
    gold_root: Path,
    dataset_path: str,
    dataset_sha256: str,
) -> dict[str, str]:
    """Precompute and checksum the game catalog for one exported Gold dataset."""
    relative_dataset_path = Path(dataset_path)
    if relative_dataset_path.is_absolute() or ".." in relative_dataset_path.parts:
        raise ValueError("Gold dataset path must stay under the Gold root")
    dataset_file = gold_root / relative_dataset_path
    catalog = _compile_game_catalog(
        dataset_file,
        relative_dataset_path.as_posix(),
        dataset_sha256,
    )
    dataset_path_digest = hashlib.sha256(
        relative_dataset_path.as_posix().encode("utf-8")
    ).hexdigest()[:16]
    relative_catalog_path = (
        Path("game_catalog")
        / f"v{GAME_CATALOG_VERSION}"
        / f"{dataset_path_digest}-{dataset_sha256[:16]}.json"
    )
    catalog_file = gold_root / relative_catalog_path
    write_json_atomic(catalog_file, catalog.model_dump(mode="json"))
    checksum = hashlib.sha256(catalog_file.read_bytes()).hexdigest()
    return {
        "dataset_path": relative_dataset_path.as_posix(),
        "dataset_sha256": dataset_sha256,
        "relative_path": relative_catalog_path.as_posix(),
        "sha256": checksum,
    }
