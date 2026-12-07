"""Bounded-memory discovery and inventory for local historical CSV files."""

import csv
from collections.abc import Collection
from pathlib import Path

from stock_market_platform.config import PROJECT_ROOT
from stock_market_platform.historical.models import (
    DatasetFileInventory,
    DatasetInventory,
    DatasetManifest,
    DatasetManifestFile,
)
from stock_market_platform.historical.schema import parse_trade_date, resolve_columns

DEFAULT_RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"


def _inspect_file(path: Path, root: Path) -> DatasetFileInventory:
    columns: tuple[str, ...] = ()
    symbol = path.stem.upper()
    missing_columns: tuple[str, ...] = ()
    duplicate_columns: tuple[str, ...] = ()
    row_count = 0
    date_parse_errors = 0
    row_width_errors = 0
    min_date = None
    max_date = None

    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        header = next(reader, None)
        if header is not None:
            columns = tuple(header)
            resolved, missing_columns, duplicate_columns = resolve_columns(columns)
            date_column_index = (
                columns.index(resolved["date"]) if "date" in resolved else None
            )
            symbol_column_index = (
                columns.index(resolved["ticker"]) if "ticker" in resolved else None
            )
            for row in reader:
                row_count += 1
                if (
                    symbol == path.stem.upper()
                    and symbol_column_index is not None
                    and symbol_column_index < len(row)
                    and row[symbol_column_index].strip()
                ):
                    symbol = row[symbol_column_index].strip().upper()
                if len(row) != len(columns):
                    row_width_errors += 1
                if date_column_index is None or date_column_index >= len(row):
                    date_parse_errors += 1
                    continue
                try:
                    row_date = parse_trade_date(row[date_column_index])
                except ValueError:
                    date_parse_errors += 1
                    continue
                min_date = row_date if min_date is None else min(min_date, row_date)
                max_date = row_date if max_date is None else max(max_date, row_date)
        else:
            missing_columns = tuple(
                sorted({"date", "open", "high", "low", "close", "volume"})
            )

    return DatasetFileInventory(
        relative_path=path.relative_to(root).as_posix(),
        category=path.parent.name.casefold(),
        symbol=symbol,
        size_bytes=path.stat().st_size,
        columns=columns,
        row_count=row_count,
        min_date=min_date,
        max_date=max_date,
        missing_columns=missing_columns,
        duplicate_columns=duplicate_columns,
        date_parse_errors=date_parse_errors,
        row_width_errors=row_width_errors,
    )


def discover_dataset(
    root: Path = DEFAULT_RAW_DATA_DIR,
    *,
    categories: Collection[str] | None = None,
    symbols: Collection[str] | None = None,
    files: Collection[str] | None = None,
) -> DatasetInventory:
    """Inventory matching CSV files without loading their rows into memory."""
    root = root.expanduser().resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)

    category_filter = {category.casefold() for category in categories or ()}
    symbol_filter = {symbol.upper() for symbol in symbols or ()}
    file_filter = {Path(file).as_posix() for file in files or ()}

    candidates = sorted(
        path
        for path in root.rglob("*")
        if path.is_file() and path.suffix.casefold() == ".csv"
    )
    selected = [
        path
        for path in candidates
        if (not category_filter or path.parent.name.casefold() in category_filter)
        and (not symbol_filter or path.stem.upper() in symbol_filter)
        and (not file_filter or path.relative_to(root).as_posix() in file_filter)
    ]
    if not selected:
        raise ValueError(f"No CSV files matched the selection under {root}")

    return DatasetInventory(
        root=root,
        files=tuple(_inspect_file(path, root) for path in selected),
    )


def build_ingestion_manifest(inventory: DatasetInventory) -> DatasetManifest:
    """Create a deterministic, JSON-serializable manifest from an inventory."""
    return DatasetManifest(
        root=inventory.root,
        files=tuple(
            DatasetManifestFile(
                relative_path=file.relative_path,
                category=file.category,
                symbol=file.symbol,
                size_bytes=file.size_bytes,
            )
            for file in inventory.files
        ),
    )
