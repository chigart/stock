"""Reproducible, streamed Parquet exports from the ClickHouse warehouse."""

import hashlib
import json
import logging
import os
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from stock_market_platform.historical.game_catalog import write_game_catalog
from stock_market_platform.historical.lake import layer_path, write_json_atomic
from stock_market_platform.historical.models import GoldDatasetReport

logger = logging.getLogger(__name__)
GOLD_SCHEMA_VERSION = "1.0"
GOLD_MANIFEST_VERSION = 1


class GoldWarehouseClient(Protocol):
    def query_row_blocks(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> Iterator[Sequence[Sequence[object]]]: ...


@dataclass(frozen=True)
class _GoldProduct:
    name: str
    table: str
    schema: pa.Schema
    order_by: str
    date_filter: str
    metric_semantics: str
    supports_symbols: bool = True
    yearly_partitioned: bool = False
    instrument_key_batch_size: int | None = None


def _schema(
    fields: Sequence[tuple[str, pa.DataType]],
    *,
    nullable: frozenset[str] = frozenset(),
) -> pa.Schema:
    return pa.schema(
        [
            pa.field(name, data_type, nullable=name in nullable)
            for name, data_type in fields
        ]
    )


_PRODUCTS = {
    "daily_market_performance": _GoldProduct(
        name="daily_market_performance",
        table="mart_daily_market_performance_yearly",
        schema=_schema(
            [
                ("trade_date", pa.date32()),
                ("source_dataset", pa.string()),
                ("category", pa.string()),
                ("instrument_count", pa.uint32()),
                ("advancing_count", pa.uint32()),
                ("declining_count", pa.uint32()),
                ("unchanged_count", pa.uint32()),
                ("average_intraday_return_pct", pa.decimal128(18, 8)),
                ("total_volume", pa.decimal128(38, 0)),
                ("dollar_volume", pa.decimal256(76, 38)),
            ],
        ),
        order_by="source_dataset, category, trade_date",
        date_filter="trade_date",
        metric_semantics="One row per source, category, and session date.",
        supports_symbols=False,
        yearly_partitioned=True,
    ),
    "instrument_performance": _GoldProduct(
        name="instrument_performance",
        table="mart_instrument_performance",
        schema=_schema(
            [
                ("instrument_key", pa.string()),
                ("source_dataset", pa.string()),
                ("category", pa.string()),
                ("symbol", pa.string()),
                ("first_date", pa.date32()),
                ("last_date", pa.date32()),
                ("first_open", pa.decimal256(76, 38)),
                ("last_close", pa.decimal256(76, 38)),
                ("period_return_pct", pa.decimal128(18, 8)),
                ("trading_days", pa.uint32()),
                ("total_volume", pa.decimal128(38, 0)),
                ("highest_price", pa.decimal256(76, 38)),
                ("lowest_price", pa.decimal256(76, 38)),
            ],
        ),
        order_by="instrument_key",
        date_filter="instrument_period",
        metric_semantics=(
            "Metrics cover each instrument's full mart period; date filters "
            "select instruments whose observed period overlaps the requested range."
        ),
    ),
    "daily_trading_volume": _GoldProduct(
        name="daily_trading_volume",
        table="mart_daily_trading_volume_yearly",
        schema=_schema(
            [
                ("instrument_key", pa.string()),
                ("trade_date", pa.date32()),
                ("source_dataset", pa.string()),
                ("category", pa.string()),
                ("symbol", pa.string()),
                ("volume", pa.decimal128(38, 0)),
                ("dollar_volume", pa.decimal256(76, 38)),
            ],
        ),
        order_by="instrument_key, trade_date",
        date_filter="trade_date",
        metric_semantics="One row per source-qualified instrument and session date.",
        yearly_partitioned=True,
        instrument_key_batch_size=64,
    ),
    "game_daily_bars": _GoldProduct(
        name="game_daily_bars",
        table="core_fact_daily_bars_yearly",
        schema=_schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_key", pa.string()),
                ("source_dataset", pa.string()),
                ("symbol", pa.string()),
                ("category", pa.string()),
                ("open", pa.decimal256(76, 38)),
                ("high", pa.decimal256(76, 38)),
                ("low", pa.decimal256(76, 38)),
                ("close", pa.decimal256(76, 38)),
                ("adjusted_close", pa.decimal256(76, 38)),
                ("volume", pa.decimal128(38, 0)),
            ],
            nullable=frozenset({"adjusted_close"}),
        ),
        order_by=(
            "instrument_key, trade_date, source_dataset, source_file, source_row"
        ),
        date_filter="trade_date",
        metric_semantics=(
            "Validated daily bars at source-qualified instrument and session grain."
        ),
        yearly_partitioned=True,
        instrument_key_batch_size=64,
    ),
}


def _selection_values(
    values: Sequence[str] | None,
    *,
    name: str,
) -> tuple[str, ...] | None:
    if values is None:
        return None
    selected = tuple(sorted({value.strip() for value in values}))
    if not selected or any(not value for value in selected):
        raise ValueError(f"{name} must contain non-empty values")
    return selected


def _selected_products(products: Sequence[str] | None) -> tuple[_GoldProduct, ...]:
    selected = tuple(_PRODUCTS) if products is None else tuple(products)
    if not selected:
        raise ValueError("At least one Gold dataset must be selected")
    unknown = sorted(set(selected) - _PRODUCTS.keys())
    if unknown:
        raise ValueError(f"Unknown Gold datasets: {', '.join(unknown)}")
    if len(set(selected)) != len(selected):
        raise ValueError("Gold dataset selections must not contain duplicates")
    return tuple(_PRODUCTS[name] for name in selected)


def _product_query(
    product: _GoldProduct,
    *,
    start_date: date | None,
    end_date: date | None,
    categories: tuple[str, ...] | None,
    symbols: tuple[str, ...] | None,
    instrument_keys: tuple[str, ...] | None = None,
) -> tuple[str, dict[str, object], dict[str, object]]:
    conditions = ["1"]
    parameters: dict[str, object] = {}
    applied: dict[str, object] = {
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": end_date.isoformat() if end_date else None,
        "categories": list(categories) if categories else None,
        "symbols": (
            list(symbols) if symbols and product.supports_symbols else None
        ),
        "requested_symbols": list(symbols) if symbols else None,
        "symbol_filter_applied": bool(symbols and product.supports_symbols),
    }
    if product.date_filter == "instrument_period":
        if start_date is not None:
            conditions.append("last_date >= {start_date:Date}")
            parameters["start_date"] = start_date
        if end_date is not None:
            conditions.append("first_date <= {end_date:Date}")
            parameters["end_date"] = end_date
    else:
        if start_date is not None:
            conditions.append("trade_date >= {start_date:Date}")
            parameters["start_date"] = start_date
        if end_date is not None:
            conditions.append("trade_date <= {end_date:Date}")
            parameters["end_date"] = end_date
    if categories:
        conditions.append("category IN {categories:Array(String)}")
        parameters["categories"] = list(categories)
    if symbols and product.supports_symbols:
        conditions.append("symbol IN {symbols:Array(String)}")
        parameters["symbols"] = list(symbols)
    if instrument_keys is not None:
        conditions.append("instrument_key IN {instrument_keys:Array(String)}")
        parameters["instrument_keys"] = list(instrument_keys)

    fields = ", ".join(product.schema.names)
    query = (
        f"SELECT {fields} FROM {product.table} FINAL "
        f"WHERE {' AND '.join(conditions)} ORDER BY {product.order_by}"
    )
    if product.yearly_partitioned:
        query += (
            " SETTINGS do_not_merge_across_partitions_select_final = 1,"
            " max_threads = 1, max_final_threads = 1, max_block_size = 8192"
        )
    return query, parameters, applied


def _instrument_key_batches(
    client: GoldWarehouseClient,
    product: _GoldProduct,
) -> tuple[tuple[str, ...], ...]:
    if product.instrument_key_batch_size is None:
        raise ValueError(f"{product.name} does not use instrument-key batching")

    query = (
        f"SELECT DISTINCT instrument_key FROM {product.table} "
        "ORDER BY instrument_key SETTINGS max_threads = 1, max_block_size = 8192"
    )
    instrument_keys = []
    previous_key: str | None = None
    for block in client.query_row_blocks(query):
        for row in block:
            if len(row) != 1:
                raise RuntimeError("ClickHouse returned an invalid instrument key")
            value = row[0]
            if isinstance(value, bytes):
                try:
                    instrument_key = value.decode("ascii")
                except UnicodeDecodeError as error:
                    raise RuntimeError(
                        "ClickHouse returned a non-ASCII instrument key"
                    ) from error
            elif isinstance(value, str):
                instrument_key = value
            else:
                raise RuntimeError("ClickHouse returned an invalid instrument key")
            if previous_key is not None and instrument_key <= previous_key:
                raise RuntimeError("ClickHouse returned unsorted instrument keys")
            instrument_keys.append(instrument_key)
            previous_key = instrument_key

    batch_size = product.instrument_key_batch_size
    return tuple(
        tuple(instrument_keys[start : start + batch_size])
        for start in range(0, len(instrument_keys), batch_size)
    )


def _write_product(
    client: GoldWarehouseClient,
    product: _GoldProduct,
    output_path: Path,
    *,
    start_date: date | None,
    end_date: date | None,
    categories: tuple[str, ...] | None,
    symbols: tuple[str, ...] | None,
) -> tuple[int, str, dict[str, object]]:
    query, parameters, applied_filters = _product_query(
        product,
        start_date=start_date,
        end_date=end_date,
        categories=categories,
        symbols=symbols,
    )
    if product.instrument_key_batch_size is None:
        queries = ((query, parameters),)
    else:
        queries = tuple(
            _product_query(
                product,
                start_date=start_date,
                end_date=end_date,
                categories=categories,
                symbols=symbols,
                instrument_keys=instrument_keys,
            )[:2]
            for instrument_keys in _instrument_key_batches(client, product)
        )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    rows_written = 0
    try:
        with tempfile.NamedTemporaryFile(
            dir=output_path.parent,
            prefix=f".{output_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)
        writer = pq.ParquetWriter(
            temporary_path,
            product.schema,
            version="2.6",
            compression="zstd",
            use_dictionary=True,
        )
        try:
            for query, parameters in queries:
                for block in client.query_row_blocks(query, parameters):
                    if not block:
                        continue
                    table = pa.Table.from_pylist(
                        [
                            dict(zip(product.schema.names, row, strict=True))
                            for row in block
                        ],
                        schema=product.schema,
                    )
                    writer.write_table(table)
                    rows_written += table.num_rows
        finally:
            writer.close()
        os.chmod(temporary_path, 0o644)
        temporary_path.replace(output_path)
    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        raise

    digest = hashlib.sha256()
    with output_path.open("rb") as exported:
        while chunk := exported.read(1024 * 1024):
            digest.update(chunk)
    return rows_written, digest.hexdigest(), applied_filters


def _read_manifest(path: Path) -> dict[str, object]:
    if not path.exists():
        return {
            "manifest_version": GOLD_MANIFEST_VERSION,
            "schema_version": GOLD_SCHEMA_VERSION,
            "datasets": [],
        }
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or manifest.get("manifest_version") != GOLD_MANIFEST_VERSION
        or manifest.get("schema_version") != GOLD_SCHEMA_VERSION
        or not isinstance(manifest.get("datasets"), list)
    ):
        raise ValueError(f"Invalid Gold manifest: {path}")
    return manifest


def export_gold_datasets(
    client: GoldWarehouseClient,
    *,
    root: Path | None = None,
    products: Sequence[str] | None = None,
    categories: Sequence[str] | None = None,
    symbols: Sequence[str] | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
) -> tuple[GoldDatasetReport, ...]:
    """Export selected warehouse products as versioned, checksummed Parquet."""
    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError("start_date must be on or before end_date")
    selected_products = _selected_products(products)
    selected_categories = _selection_values(categories, name="categories")
    selected_symbols = _selection_values(symbols, name="symbols")
    selection = {
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": end_date.isoformat() if end_date else None,
        "categories": list(selected_categories) if selected_categories else None,
        "symbols": list(selected_symbols) if selected_symbols else None,
    }
    selection_digest = hashlib.sha256(
        json.dumps(selection, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:16]
    gold_root = layer_path("gold", root)
    gold_root.mkdir(parents=True, exist_ok=True)
    manifest_path = gold_root / "manifest.json"
    manifest = _read_manifest(manifest_path)
    datasets: dict[str, dict[str, object]] = {}
    manifest_datasets = manifest.get("datasets")
    if not isinstance(manifest_datasets, list):
        raise ValueError(f"Invalid Gold manifest: {manifest_path}")
    for entry in manifest_datasets:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("dataset"), str)
            or not isinstance(entry.get("selection_id"), str)
        ):
            raise ValueError(f"Invalid Gold manifest dataset entry: {manifest_path}")
        datasets[f"{entry['dataset']}:{entry['selection_id']}"] = entry
    raw_catalogs = manifest.get("game_catalogs", [])
    if not isinstance(raw_catalogs, list) or any(
        not isinstance(entry, dict)
        or not isinstance(entry.get("dataset_path"), str)
        for entry in raw_catalogs
    ):
        raise ValueError(f"Invalid Gold game catalogs: {manifest_path}")
    game_catalogs = {
        str(entry["dataset_path"]): entry for entry in raw_catalogs
    }
    reports = []
    for product in selected_products:
        relative_path = (
            Path(product.name)
            / f"v{GOLD_SCHEMA_VERSION}"
            / f"{selection_digest}.parquet"
        )
        output_path = gold_root / relative_path
        rows_written, checksum, applied_filters = _write_product(
            client,
            product,
            output_path,
            start_date=start_date,
            end_date=end_date,
            categories=selected_categories,
            symbols=selected_symbols,
        )
        report = GoldDatasetReport(
            dataset=product.name,
            relative_path=relative_path.as_posix(),
            rows_written=rows_written,
            sha256=checksum,
            schema_version=GOLD_SCHEMA_VERSION,
        )
        datasets[f"{product.name}:{selection_digest}"] = {
            **report.model_dump(mode="json"),
            "selection_id": selection_digest,
            "source_table": product.table,
            "filters": applied_filters,
            "metric_semantics": product.metric_semantics,
        }
        if product.name == "game_daily_bars":
            game_catalogs[relative_path.as_posix()] = write_game_catalog(
                gold_root,
                relative_path.as_posix(),
                checksum,
            )
        reports.append(report)
        logger.info(
            "Exported Gold dataset: dataset=%s rows=%d path=%s",
            product.name,
            rows_written,
            relative_path,
        )

    manifest["generated_at"] = datetime.now(timezone.utc).isoformat()
    manifest["datasets"] = [
        datasets[key] for key in sorted(datasets)
    ]
    manifest["game_catalogs"] = [
        game_catalogs[key] for key in sorted(game_catalogs)
    ]
    write_json_atomic(manifest_path, manifest)
    return tuple(reports)
