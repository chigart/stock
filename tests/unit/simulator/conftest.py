import hashlib
import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stock_market_platform.historical.game_catalog import write_game_catalog

GOLD_SCHEMA = pa.schema(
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
    ]
)


def make_bar(
    instrument_key: str,
    trade_date: date,
    *,
    open_price: str = "10",
    high: str = "12",
    low: str = "9",
    close: str = "11",
    volume: str = "100",
    category: str = "nasdaq",
) -> dict[str, Any]:
    return {
        "trade_date": trade_date,
        "instrument_key": instrument_key,
        "source_dataset": "test-source",
        "symbol": instrument_key.upper(),
        "category": category,
        "open": Decimal(open_price),
        "high": Decimal(high),
        "low": Decimal(low),
        "close": Decimal(close),
        "adjusted_close": Decimal(close),
        "volume": Decimal(volume),
    }


def write_gold(root: Path, records: list[dict[str, Any]]) -> Path:
    relative_path = Path("game_daily_bars/v1.0/test.parquet")
    output = root / relative_path
    output.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(records, schema=GOLD_SCHEMA)
    pq.write_table(table, output, compression="zstd")
    dataset_checksum = hashlib.sha256(output.read_bytes()).hexdigest()
    root.mkdir(parents=True, exist_ok=True)
    catalog_entry = write_game_catalog(
        root,
        relative_path.as_posix(),
        dataset_checksum,
    )
    manifest = {
        "manifest_version": 1,
        "schema_version": "1.0",
        "datasets": [
            {
                "dataset": "game_daily_bars",
                "relative_path": relative_path.as_posix(),
                "rows_written": table.num_rows,
                "sha256": dataset_checksum,
                "schema_version": "1.0",
                "selection_id": "test",
            }
        ],
        "game_catalogs": [catalog_entry],
    }
    (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return output


@pytest.fixture
def gold_writer():
    return write_gold
