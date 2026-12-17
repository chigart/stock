import hashlib
import json
from collections.abc import MutableMapping
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import stock_market_platform.simulator.dataset as dataset_module
from stock_market_platform.simulator.catalog import load_gold_game_catalog
from stock_market_platform.simulator.dataset import (
    _market_data_row_groups,
    inspect_gold_dataset,
    load_gold_market_data,
    rank_gold_instruments_by_volume,
)
from tests.unit.simulator.conftest import make_bar


def test_load_gold_market_data_validates_and_indexes_selected_bars(
    tmp_path: Path,
    gold_writer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(dataset_module, "_MARKET_DATA_SCAN_BATCH_SIZE", 1)
    gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2)),
            make_bar("key-a", date(2020, 1, 3)),
            make_bar("key-b", date(2020, 1, 3), category="nyse"),
        ],
    )

    data = load_gold_market_data(
        tmp_path,
        instrument_keys=("key-a",),
        start_date=date(2020, 1, 2),
        end_date=date(2020, 1, 3),
    )

    assert data.sessions == (date(2020, 1, 2), date(2020, 1, 3))
    assert data.instruments["key-a"].symbol == "KEY-A"
    bar = data.bar_for("key-a", date(2020, 1, 2))
    assert bar is not None
    assert bar.close == 11
    session_bars = data.bars_on(date(2020, 1, 3))
    assert tuple(session_bars) == ("key-a",)
    assert not isinstance(session_bars, MutableMapping)
    cached = load_gold_market_data(
        tmp_path,
        instrument_keys=("key-a",),
        start_date=date(2020, 1, 2),
        end_date=date(2020, 1, 3),
    )
    assert cached is data


def test_rank_gold_instruments_by_volume_uses_range_and_stable_ties(
    tmp_path: Path,
    gold_writer,
) -> None:
    gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2), volume="100"),
            make_bar("key-a", date(2020, 1, 3), volume="200"),
            make_bar("key-b", date(2020, 1, 2), volume="400"),
            make_bar("key-c", date(2020, 1, 3), volume="400"),
            make_bar("key-a", date(2020, 1, 4), volume="10000"),
        ],
    )

    ranked = rank_gold_instruments_by_volume(
        tmp_path,
        instrument_keys=("key-a", "key-b", "key-c"),
        start_date=date(2020, 1, 2),
        end_date=date(2020, 1, 3),
    )

    assert ranked == ("key-b", "key-c", "key-a")


def test_load_gold_game_catalog_checks_manifest_binding_and_checksum(
    tmp_path: Path,
    gold_writer,
) -> None:
    gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2)),
            make_bar("key-a", date(2020, 1, 3)),
        ],
    )

    catalog, version = load_gold_game_catalog(tmp_path)

    assert catalog.dataset_path == "game_daily_bars/v1.0/test.parquet"
    assert catalog.inspection is not None
    assert catalog.inspection.instruments[0].instrument.symbol == "KEY-A"
    assert version == hashlib.sha256(
        (tmp_path / "manifest.json").read_bytes()
    ).hexdigest()

    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    catalog_path = tmp_path / manifest["game_catalogs"][0]["relative_path"]
    catalog_path.write_text("{}")
    with pytest.raises(ValueError, match="catalog checksum mismatch"):
        load_gold_game_catalog(tmp_path)


def test_rank_gold_instruments_sums_volume_beyond_decimal128_precision(
    tmp_path: Path,
    gold_writer,
) -> None:
    large_volume = Decimal("9" * 38)
    gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2), volume=str(large_volume)),
            make_bar("key-a", date(2020, 1, 3), volume=str(large_volume)),
            make_bar("key-b", date(2020, 1, 2), volume=str(large_volume)),
        ],
    )

    ranked = rank_gold_instruments_by_volume(
        tmp_path,
        instrument_keys=("key-a", "key-b"),
        start_date=date(2020, 1, 2),
        end_date=date(2020, 1, 3),
    )

    assert ranked == ("key-a", "key-b")


def test_rank_gold_instruments_rechecks_checksum_after_file_replacement(
    tmp_path: Path,
    gold_writer,
) -> None:
    dataset = gold_writer(tmp_path, [make_bar("key-a", date(2020, 1, 2))])
    rank_gold_instruments_by_volume(
        tmp_path,
        instrument_keys=("key-a",),
        start_date=date(2020, 1, 2),
        end_date=date(2020, 1, 2),
    )
    with dataset.open("ab") as output:
        output.write(b"changed")

    with pytest.raises(ValueError, match="checksum mismatch"):
        rank_gold_instruments_by_volume(
            tmp_path,
            instrument_keys=("key-a",),
            start_date=date(2020, 1, 2),
            end_date=date(2020, 1, 2),
        )


def test_inspect_gold_dataset_aggregates_instrument_coverage(
    tmp_path: Path,
    gold_writer,
) -> None:
    gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2)),
            make_bar("key-a", date(2020, 1, 3)),
            make_bar("key-b", date(2020, 1, 3)),
        ],
    )

    inspection = inspect_gold_dataset(tmp_path)

    assert inspection.session_count == 2
    assert inspection.first_session == date(2020, 1, 2)
    assert inspection.last_session == date(2020, 1, 3)
    assert [
        (coverage.instrument.instrument_key, coverage.first_date, coverage.last_date)
        for coverage in inspection.instruments
    ] == [
        ("key-a", date(2020, 1, 2), date(2020, 1, 3)),
        ("key-b", date(2020, 1, 3), date(2020, 1, 3)),
    ]


def test_load_gold_rejects_checksum_mismatch(tmp_path: Path, gold_writer) -> None:
    dataset = gold_writer(tmp_path, [make_bar("key-a", date(2020, 1, 2))])
    load_gold_market_data(
        tmp_path,
        instrument_keys=("key-a",),
        start_date=date(2020, 1, 2),
        end_date=date(2020, 1, 2),
    )
    with dataset.open("ab") as output:
        output.write(b"changed")

    with pytest.raises(ValueError, match="checksum mismatch"):
        load_gold_market_data(
            tmp_path,
            instrument_keys=("key-a",),
            start_date=date(2020, 1, 2),
            end_date=date(2020, 1, 2),
        )


def test_load_gold_rejects_duplicate_instrument_sessions(
    tmp_path: Path,
    gold_writer,
) -> None:
    gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2020, 1, 2)),
            make_bar("key-a", date(2020, 1, 2), close="10"),
        ],
    )

    with pytest.raises(ValueError, match="Ambiguous duplicate"):
        load_gold_market_data(
            tmp_path,
            instrument_keys=("key-a",),
            start_date=date(2020, 1, 2),
            end_date=date(2020, 1, 2),
        )


def test_load_gold_requires_requested_instrument_coverage(
    tmp_path: Path,
    gold_writer,
) -> None:
    gold_writer(tmp_path, [make_bar("key-a", date(2020, 1, 2))])

    with pytest.raises(ValueError, match="unavailable"):
        load_gold_market_data(
            tmp_path,
            instrument_keys=("missing",),
            start_date=date(2020, 1, 2),
            end_date=date(2020, 1, 2),
        )


def test_load_gold_rejects_schema_mismatch(tmp_path: Path, gold_writer) -> None:
    dataset = gold_writer(tmp_path, [make_bar("key-a", date(2020, 1, 2))])
    pq.write_table(pa.table({"unexpected": [1]}), dataset)
    manifest_path = tmp_path / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["datasets"][0]["sha256"] = hashlib.sha256(
        dataset.read_bytes()
    ).hexdigest()
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="schema mismatch"):
        load_gold_market_data(
            tmp_path,
            instrument_keys=("key-a",),
            start_date=date(2020, 1, 2),
            end_date=date(2020, 1, 2),
        )


def test_market_data_row_groups_prune_unmatched_keys_and_dates(
    tmp_path: Path,
    gold_writer,
) -> None:
    dataset = gold_writer(
        tmp_path,
        [
            make_bar("key-a", date(2000, 1, 3)),
            make_bar("key-b", date(2020, 1, 2)),
            make_bar("key-c", date(2022, 1, 3)),
        ],
    )
    pq.write_table(pq.read_table(dataset), dataset, row_group_size=1)

    row_groups = _market_data_row_groups(
        pq.ParquetFile(dataset),
        ("key-b", "key-c"),
        date(2019, 1, 1),
        date(2021, 1, 1),
    )

    assert row_groups == (1,)
