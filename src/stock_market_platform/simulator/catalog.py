"""Load and validate precompiled Gold game catalogs."""

import hashlib
from functools import lru_cache
from pathlib import Path

from stock_market_platform.simulator.game_catalog import PrecompiledGameCatalog
from stock_market_platform.simulator.gold_manifest import (
    dataset_cache_identity,
    gold_manifest_version,
    read_gold_manifest,
    resolve_gold_path,
    select_game_dataset_entry,
)


def load_gold_game_catalog(
    gold_root: Path,
    *,
    dataset_path: str | None = None,
) -> tuple[PrecompiledGameCatalog, str]:
    """Load the checksummed precompiled catalog matching a Gold game dataset."""
    resolved_root = gold_root.expanduser().resolve()
    dataset_version = gold_manifest_version(resolved_root)
    manifest = read_gold_manifest(resolved_root)
    dataset_entry = select_game_dataset_entry(manifest, dataset_path)
    dataset_relative_path = dataset_entry.get("relative_path")
    dataset_checksum = dataset_entry.get("sha256")
    dataset_rows = dataset_entry.get("rows_written")
    if (
        not isinstance(dataset_relative_path, str)
        or not isinstance(dataset_checksum, str)
        or not isinstance(dataset_rows, int)
    ):
        raise ValueError("Gold dataset entry has invalid file metadata")

    raw_catalogs = manifest.get("game_catalogs")
    if not isinstance(raw_catalogs, list):
        raise ValueError("Gold manifest has no precompiled game catalog")
    matches = [
        item
        for item in raw_catalogs
        if isinstance(item, dict)
        and item.get("dataset_path") == dataset_relative_path
        and item.get("dataset_sha256") == dataset_checksum
    ]
    if len(matches) != 1:
        raise ValueError(
            "Gold manifest has no unique precompiled catalog for game_daily_bars; "
            "regenerate the Gold game dataset"
        )
    catalog_entry = matches[0]
    catalog_checksum = catalog_entry.get("sha256")
    if not isinstance(catalog_checksum, str):
        raise ValueError("Gold game catalog has an invalid SHA-256 checksum")
    catalog_file = resolve_gold_path(
        resolved_root,
        catalog_entry.get("relative_path"),
    )
    try:
        catalog = _load_precompiled_game_catalog_cached(
            str(catalog_file),
            catalog_checksum,
            dataset_cache_identity(catalog_file),
        )
    except OSError as error:
        raise ValueError(f"Cannot read Gold game catalog {catalog_file}: {error}") from error
    if (
        catalog.dataset_path != dataset_relative_path
        or catalog.dataset_sha256 != dataset_checksum
        or catalog.dataset_rows != dataset_rows
    ):
        raise ValueError("Gold game catalog does not match its game_daily_bars dataset")
    return catalog, dataset_version


@lru_cache(maxsize=4)
def _load_precompiled_game_catalog_cached(
    catalog_file: str,
    expected_checksum: str,
    file_identity: tuple[int, int, int, int, int],
) -> PrecompiledGameCatalog:
    path = Path(catalog_file)
    try:
        payload = path.read_bytes()
    except OSError as error:
        raise ValueError(f"Cannot read Gold game catalog {path}: {error}") from error
    if hashlib.sha256(payload).hexdigest() != expected_checksum:
        raise ValueError(f"Gold game catalog checksum mismatch: {path}")
    return PrecompiledGameCatalog.model_validate_json(payload)
