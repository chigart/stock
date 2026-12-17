import hashlib
import json
import stat
from collections.abc import Iterator, Mapping, Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from stock_market_platform.historical.gold import export_gold_datasets


class _FakeGoldClient:
    def __init__(
        self,
        blocks: Sequence[Sequence[Sequence[object]]] = (),
        *,
        instrument_keys: Sequence[str | bytes] = (),
    ) -> None:
        self.blocks = blocks
        self.instrument_keys = instrument_keys
        self.queries: list[tuple[str, Mapping[str, object] | None]] = []

    def query_row_blocks(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> Iterator[Sequence[Sequence[object]]]:
        self.queries.append((query, parameters))
        if query.startswith("SELECT DISTINCT instrument_key"):
            if self.instrument_keys:
                yield [(key,) for key in self.instrument_keys]
            return
        yield from self.blocks


def test_gold_game_export_is_streamed_reproducible_and_checksummed(
    tmp_path: Path,
) -> None:
    client = _FakeGoldClient(
        [
            [
                (
                    date(2020, 1, 2),
                    "instrument-key",
                    "source-data",
                    "ABC",
                    "nyse",
                    Decimal("10"),
                    Decimal("12"),
                    Decimal("9"),
                    Decimal("11"),
                    Decimal("10.5"),
                    Decimal("100"),
                )
            ],
            [],
        ],
        instrument_keys=(b"instrument-key",),
    )
    filters = {
        "root": tmp_path / "lake",
        "products": ("game_daily_bars",),
        "categories": ("nyse",),
        "symbols": ("ABC",),
        "start_date": date(2020, 1, 1),
        "end_date": date(2020, 1, 31),
    }

    first = export_gold_datasets(client, **filters)
    second = export_gold_datasets(client, **filters)

    assert first == second
    assert first[0].rows_written == 1
    output = tmp_path / "lake" / "gold" / first[0].relative_path
    assert stat.S_IMODE(output.stat().st_mode) == 0o644
    assert hashlib.sha256(output.read_bytes()).hexdigest() == first[0].sha256
    assert pq.read_table(output).to_pylist() == [
        {
            "trade_date": date(2020, 1, 2),
            "instrument_key": "instrument-key",
            "source_dataset": "source-data",
            "symbol": "ABC",
            "category": "nyse",
            "open": Decimal("10.00000000000000000000000000000000000000"),
            "high": Decimal("12.00000000000000000000000000000000000000"),
            "low": Decimal("9.00000000000000000000000000000000000000"),
            "close": Decimal("11.00000000000000000000000000000000000000"),
            "adjusted_close": Decimal(
                "10.50000000000000000000000000000000000000"
            ),
            "volume": Decimal("100"),
        }
    ]
    query, parameters = client.queries[1]
    assert "trade_date >= {start_date:Date}" in query
    assert "symbol IN {symbols:Array(String)}" in query
    assert parameters == {
        "start_date": date(2020, 1, 1),
        "end_date": date(2020, 1, 31),
        "categories": ["nyse"],
        "symbols": ["ABC"],
        "instrument_keys": ["instrument-key"],
    }
    manifest_path = tmp_path / "lake" / "gold" / "manifest.json"
    assert stat.S_IMODE(manifest_path.stat().st_mode) == 0o644
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert len(manifest["datasets"]) == 1
    assert manifest["datasets"][0]["sha256"] == first[0].sha256
    assert manifest["datasets"][0]["filters"]["symbols"] == ["ABC"]


def test_gold_export_precomputes_game_catalog_and_quick_start_ranking(
    tmp_path: Path,
) -> None:
    rows = []
    for instrument_key, symbol, volume in (
        ("key-a", "AAA", Decimal("10")),
        ("key-b", "BBB", Decimal("1000")),
    ):
        for trade_date in (
            date(2020, 2, 19),
            date(2020, 2, 20),
            date(2020, 8, 3),
        ):
            rows.append(
                (
                    trade_date,
                    instrument_key,
                    "source-data",
                    symbol,
                    "nasdaq",
                    Decimal("10"),
                    Decimal("12"),
                    Decimal("9"),
                    Decimal("11"),
                    Decimal("10.5"),
                    volume,
                )
            )
    client = _FakeGoldClient(
        [rows],
        instrument_keys=("key-a", "key-b"),
    )

    report = export_gold_datasets(
        client,
        root=tmp_path / "lake",
        products=("game_daily_bars",),
    )[0]

    gold_root = tmp_path / "lake" / "gold"
    manifest = json.loads((gold_root / "manifest.json").read_text(encoding="utf-8"))
    catalog_entry = manifest["game_catalogs"][0]
    catalog_path = gold_root / catalog_entry["relative_path"]
    catalog = json.loads(catalog_path.read_text(encoding="utf-8"))

    assert catalog_entry["dataset_path"] == report.relative_path
    assert catalog_entry["dataset_sha256"] == report.sha256
    assert hashlib.sha256(catalog_path.read_bytes()).hexdigest() == catalog_entry["sha256"]
    assert catalog["inspection"]["session_count"] == 3
    assert catalog["preset_rankings"]["covid_crash"] == ["key-b", "key-a"]
    assert {
        row["instrument"]["instrument_key"]
        for row in catalog["inspection"]["instruments"]
    } == {"key-a", "key-b"}


def test_market_product_marks_symbol_filter_as_not_applied(tmp_path: Path) -> None:
    client = _FakeGoldClient()

    report = export_gold_datasets(
        client,
        root=tmp_path / "lake",
        products=("daily_market_performance",),
        symbols=("ABC",),
    )

    assert report[0].rows_written == 0
    query, parameters = client.queries[0]
    assert "symbol IN" not in query
    assert parameters == {}
    manifest = json.loads(
        (tmp_path / "lake" / "gold" / "manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["datasets"][0]["filters"]["symbols"] is None
    assert manifest["datasets"][0]["filters"]["requested_symbols"] == ["ABC"]
    assert manifest["datasets"][0]["filters"]["symbol_filter_applied"] is False


def test_yearly_gold_tables_finalize_each_partition(tmp_path: Path) -> None:
    client = _FakeGoldClient(instrument_keys=("instrument-key",))

    export_gold_datasets(
        client,
        root=tmp_path / "lake",
        products=(
            "daily_trading_volume",
            "game_daily_bars",
            "instrument_performance",
        ),
    )

    export_queries = [
        query
        for query, _ in client.queries
        if not query.startswith("SELECT DISTINCT instrument_key")
    ]
    assert all(
        "SETTINGS do_not_merge_across_partitions_select_final = 1,"
        " max_threads = 1, max_final_threads = 1, max_block_size = 8192" in query
        for query in export_queries[:2]
    )
    assert "do_not_merge_across_partitions_select_final" not in export_queries[2]


def test_keyed_gold_exports_split_instrument_keys_into_batches(
    tmp_path: Path,
) -> None:
    instrument_keys = tuple(f"key-{index:04d}" for index in range(65))
    client = _FakeGoldClient(instrument_keys=instrument_keys)

    export_gold_datasets(
        client,
        root=tmp_path / "lake",
        products=("daily_trading_volume",),
    )

    queries = [
        (query, parameters)
        for query, parameters in client.queries
        if "instrument_key IN" in query
    ]
    assert len(queries) == 2
    assert queries[0][1] == {"instrument_keys": list(instrument_keys[:64])}
    assert queries[1][1] == {"instrument_keys": list(instrument_keys[64:])}


def test_gold_export_rejects_reversed_date_range(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="start_date"):
        export_gold_datasets(
            _FakeGoldClient(),
            root=tmp_path / "lake",
            start_date=date(2020, 2, 1),
            end_date=date(2020, 1, 1),
        )
