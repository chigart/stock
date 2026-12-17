"""Validated access to Gold manifests and their dataset files."""

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path

GOLD_MANIFEST_VERSION = 1
GOLD_SCHEMA_VERSION = "1.0"


def read_gold_manifest(gold_root: Path) -> dict[str, object]:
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
    if not isinstance(manifest.get("datasets"), list):
        raise ValueError("Gold manifest datasets must be a list")
    return manifest


def gold_manifest_version(gold_root: Path) -> str:
    """Return the version hash of a structurally valid Gold manifest."""
    manifest_path = gold_root.expanduser().resolve() / "manifest.json"
    try:
        manifest_bytes = manifest_path.read_bytes()
    except OSError as error:
        raise ValueError(f"Cannot read Gold manifest {manifest_path}: {error}") from error
    read_gold_manifest(manifest_path.parent)
    return hashlib.sha256(manifest_bytes).hexdigest()


def select_game_dataset_entry(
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


def resolve_gold_path(gold_root: Path, relative_path: object) -> Path:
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


def dataset_cache_identity(path: Path) -> tuple[int, int, int, int, int]:
    stat = path.stat()
    return (
        stat.st_dev,
        stat.st_ino,
        stat.st_size,
        stat.st_mtime_ns,
        stat.st_ctime_ns,
    )
