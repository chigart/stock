"""Shared paths, metadata, and manifest operations for the local data lake."""

import hashlib
import json
import os
import tempfile
from pathlib import Path
from urllib.parse import quote

from stock_market_platform.config import load_data_lake_settings

DATASET_VERSION = "1"
MANIFEST_VERSION = 1


def lake_root(root: Path | None = None) -> Path:
    selected = load_data_lake_settings().root if root is None else root
    return selected.expanduser().resolve()


def layer_path(layer: str, root: Path | None = None) -> Path:
    if layer not in {"raw", "bronze", "silver", "gold"}:
        raise ValueError(f"Unknown data lake layer: {layer}")
    return lake_root(root) / layer


def source_dataset(category: str) -> str:
    if category == "delisted":
        return "arandkei-delisted-assets-archive"
    return "paultimothymooney-stock-market-data"


def partition_value(value: str) -> str:
    return quote(value, safe="") or "_"


def file_fingerprint(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def read_layer_manifest(path: Path, layer: str) -> dict[str, object]:
    if not path.exists():
        return {
            "manifest_version": MANIFEST_VERSION,
            "dataset_version": DATASET_VERSION,
            "layer": layer,
            "files": {},
        }

    value = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(value, dict)
        or value.get("manifest_version") != MANIFEST_VERSION
        or value.get("dataset_version") != DATASET_VERSION
        or value.get("layer") != layer
        or not isinstance(value.get("files"), dict)
    ):
        raise ValueError(f"Invalid {layer} manifest: {path}")
    return value


def write_json_atomic(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as output:
            temporary_path = Path(output.name)
            json.dump(value, output, indent=2, sort_keys=True)
            output.write("\n")
            os.fchmod(output.fileno(), 0o644)
            output.flush()
            os.fsync(output.fileno())
        temporary_path.replace(path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
