"""Versioned, additive ClickHouse schema migrations."""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol

from stock_market_platform.clickhouse.historical_migration import (
    MIGRATION_5_PREPARE_STATEMENTS,
    copy_historical_tables_by_year,
)

_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class QueryResult(Protocol):
    @property
    def result_set(self) -> Sequence[Sequence[object]]: ...


class ClickHouseConnection(Protocol):
    def command(self, cmd: str) -> object: ...

    def query(
        self,
        query: str,
        parameters: dict[str, object] | Sequence[object] | None = None,
    ) -> QueryResult: ...

    def query_row_block_stream(
        self,
        query: str,
        parameters: dict[str, object] | Sequence[object] | None = None,
    ) -> AbstractContextManager[Iterator[Sequence[Sequence[object]]]]: ...

    def insert(
        self,
        table: str,
        data: Sequence[Sequence[object]],
        column_names: Sequence[str],
        database: str | None = None,
    ) -> object: ...

    def close(self) -> None: ...


@dataclass(frozen=True)
class SchemaMigration:
    version: int
    statements: tuple[str, ...]


_MIGRATIONS = (
    SchemaMigration(
        version=1,
        statements=(
            """
            CREATE TABLE IF NOT EXISTS `{database}`.market_trades
            (
                event_id UUID,
                schema_version UInt16,
                source LowCardinality(String),
                provider_feed Nullable(String),
                event_time DateTime64(6, 'UTC'),
                received_at Nullable(DateTime64(6, 'UTC')),
                symbol LowCardinality(String),
                trade_id String,
                price Decimal(18, 10),
                quantity Decimal(18, 10),
                exchange String,
                currency Nullable(String),
                conditions Array(String),
                tape Nullable(String)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(event_time)
            ORDER BY (symbol, event_time, event_id)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.market_quotes
            (
                event_id UUID,
                schema_version UInt16,
                source LowCardinality(String),
                provider_feed Nullable(String),
                event_time DateTime64(6, 'UTC'),
                received_at Nullable(DateTime64(6, 'UTC')),
                symbol LowCardinality(String),
                bid_price Decimal(18, 10),
                ask_price Decimal(18, 10),
                bid_size Decimal(18, 10),
                ask_size Decimal(18, 10),
                bid_exchange String,
                ask_exchange String,
                currency Nullable(String),
                conditions Array(String),
                tape Nullable(String)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(event_time)
            ORDER BY (symbol, event_time, event_id)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.market_bars
            (
                event_id UUID,
                schema_version UInt16,
                source LowCardinality(String),
                provider_feed Nullable(String),
                received_at Nullable(DateTime64(6, 'UTC')),
                symbol LowCardinality(String),
                interval String,
                window_start DateTime64(6, 'UTC'),
                window_end DateTime64(6, 'UTC'),
                open Decimal(18, 10),
                high Decimal(18, 10),
                low Decimal(18, 10),
                close Decimal(18, 10),
                volume Decimal(18, 10),
                vwap Nullable(Decimal(18, 10)),
                trade_count Nullable(UInt64)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(window_start)
            ORDER BY (symbol, interval, window_start, event_id)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.trade_aggregates_1m
            (
                event_type LowCardinality(String),
                schema_version UInt16,
                aggregation_id String,
                symbol LowCardinality(String),
                window_start DateTime64(6, 'UTC'),
                window_end DateTime64(6, 'UTC'),
                trade_count UInt64,
                total_volume Decimal(38, 10),
                vwap Nullable(Decimal(18, 10)),
                min_price Decimal(18, 10),
                max_price Decimal(18, 10),
                avg_price Decimal(18, 10)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(window_start)
            ORDER BY (symbol, window_start)
            """,
        ),
    ),
    SchemaMigration(
        version=2,
        statements=(
            """
            CREATE TABLE IF NOT EXISTS `{database}`.historical_daily_bars
            (
                dataset_root String,
                source_file String,
                source_row UInt64,
                trade_date Date,
                symbol LowCardinality(String),
                category LowCardinality(String),
                open Decimal(38, 18),
                high Decimal(38, 18),
                low Decimal(38, 18),
                close Decimal(38, 18),
                volume Decimal(38, 0),
                adjusted_close Nullable(Decimal(38, 18))
            )
            ENGINE = ReplacingMergeTree
            PARTITION BY toYYYYMM(trade_date)
            ORDER BY (trade_date, dataset_root, source_file, source_row)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.historical_ingestion_checkpoints
            (
                dataset_root String,
                source_file String,
                file_fingerprint FixedString(64),
                last_source_row UInt64,
                completed Bool,
                updated_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(updated_at)
            ORDER BY (dataset_root, source_file)
            """,
        ),
    ),
    SchemaMigration(
        version=3,
        statements=(
            """
            CREATE TABLE IF NOT EXISTS `{database}`.staging_historical_bars
            (
                instrument_key FixedString(64),
                source_dataset LowCardinality(String),
                dataset_version String,
                source_file String,
                source_row UInt64,
                symbol LowCardinality(String),
                category LowCardinality(String),
                exchange Nullable(String),
                trade_date Date,
                open Decimal(38, 18),
                high Decimal(38, 18),
                low Decimal(38, 18),
                close Decimal(38, 18),
                volume Decimal(38, 0),
                adjusted_close Nullable(Decimal(38, 18)),
                loaded_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(loaded_at)
            PARTITION BY toYYYYMM(trade_date)
            ORDER BY
                (source_dataset, category, instrument_key, trade_date, source_file, source_row)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.staging_historical_load_checkpoints
            (
                source_file String,
                file_fingerprint FixedString(64),
                rows_loaded UInt64,
                completed Bool,
                updated_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(updated_at)
            ORDER BY source_file
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.core_dim_instrument
            (
                instrument_key FixedString(64),
                source_dataset LowCardinality(String),
                symbol LowCardinality(String),
                category LowCardinality(String),
                exchange Nullable(String),
                first_seen Date,
                last_seen Date,
                source_files Array(String),
                loaded_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(loaded_at)
            ORDER BY instrument_key
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.core_dim_date
            (
                date_key UInt32,
                trade_date Date,
                year UInt16,
                quarter UInt8,
                month UInt8,
                day UInt8,
                day_of_week UInt8,
                is_weekend Bool,
                loaded_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(loaded_at)
            ORDER BY date_key
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.core_fact_daily_bars
            (
                instrument_key FixedString(64),
                source_dataset LowCardinality(String),
                dataset_version String,
                source_file String,
                source_row UInt64,
                symbol LowCardinality(String),
                category LowCardinality(String),
                trade_date Date,
                open Decimal(38, 18),
                high Decimal(38, 18),
                low Decimal(38, 18),
                close Decimal(38, 18),
                volume Decimal(38, 0),
                adjusted_close Nullable(Decimal(38, 18)),
                loaded_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(loaded_at)
            PARTITION BY toYYYYMM(trade_date)
            ORDER BY
                (instrument_key, trade_date, source_dataset, source_file, source_row)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.mart_daily_market_performance
            (
                trade_date Date,
                source_dataset LowCardinality(String),
                category LowCardinality(String),
                instrument_count UInt32,
                advancing_count UInt32,
                declining_count UInt32,
                unchanged_count UInt32,
                average_intraday_return_pct Decimal(18, 8),
                total_volume Decimal(38, 0),
                dollar_volume Decimal(38, 18),
                generated_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(generated_at)
            PARTITION BY toYYYYMM(trade_date)
            ORDER BY (source_dataset, category, trade_date)
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.mart_instrument_performance
            (
                instrument_key FixedString(64),
                source_dataset LowCardinality(String),
                category LowCardinality(String),
                symbol LowCardinality(String),
                first_date Date,
                last_date Date,
                first_open Decimal(38, 18),
                last_close Decimal(38, 18),
                period_return_pct Decimal(18, 8),
                trading_days UInt32,
                total_volume Decimal(38, 0),
                highest_price Decimal(38, 18),
                lowest_price Decimal(38, 18),
                generated_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(generated_at)
            ORDER BY instrument_key
            """,
            """
            CREATE TABLE IF NOT EXISTS `{database}`.mart_daily_trading_volume
            (
                instrument_key FixedString(64),
                trade_date Date,
                source_dataset LowCardinality(String),
                category LowCardinality(String),
                symbol LowCardinality(String),
                volume Decimal(38, 0),
                dollar_volume Decimal(38, 18),
                generated_at DateTime64(6, 'UTC')
            )
            ENGINE = ReplacingMergeTree(generated_at)
            PARTITION BY toYYYYMM(trade_date)
            ORDER BY (instrument_key, trade_date)
            """,
        ),
    ),
    SchemaMigration(
        version=4,
        statements=(
            """
            ALTER TABLE `{database}`.historical_daily_bars
                MODIFY COLUMN open Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.historical_daily_bars
                MODIFY COLUMN high Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.historical_daily_bars
                MODIFY COLUMN low Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.historical_daily_bars
                MODIFY COLUMN close Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.historical_daily_bars
                MODIFY COLUMN adjusted_close Nullable(Decimal(76, 38))
            """,
            """
            ALTER TABLE `{database}`.staging_historical_bars
                MODIFY COLUMN open Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.staging_historical_bars
                MODIFY COLUMN high Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.staging_historical_bars
                MODIFY COLUMN low Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.staging_historical_bars
                MODIFY COLUMN close Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.staging_historical_bars
                MODIFY COLUMN adjusted_close Nullable(Decimal(76, 38))
            """,
            """
            ALTER TABLE `{database}`.core_fact_daily_bars
                MODIFY COLUMN open Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.core_fact_daily_bars
                MODIFY COLUMN high Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.core_fact_daily_bars
                MODIFY COLUMN low Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.core_fact_daily_bars
                MODIFY COLUMN close Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.core_fact_daily_bars
                MODIFY COLUMN adjusted_close Nullable(Decimal(76, 38))
            """,
            """
            ALTER TABLE `{database}`.mart_daily_market_performance
                MODIFY COLUMN dollar_volume Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.mart_instrument_performance
                MODIFY COLUMN first_open Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.mart_instrument_performance
                MODIFY COLUMN last_close Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.mart_instrument_performance
                MODIFY COLUMN highest_price Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.mart_instrument_performance
                MODIFY COLUMN lowest_price Decimal(76, 38)
            """,
            """
            ALTER TABLE `{database}`.mart_daily_trading_volume
                MODIFY COLUMN dollar_volume Decimal(76, 38)
            """,
        ),
    ),
    SchemaMigration(
        version=5,
        statements=MIGRATION_5_PREPARE_STATEMENTS,
    ),
)


def initialize_schema(
    client: ClickHouseConnection,
    database: str = "market_data",
) -> None:
    """Apply pending schema migrations while preserving logical table data."""
    if not _IDENTIFIER_PATTERN.fullmatch(database):
        raise ValueError("ClickHouse database must be a simple SQL identifier")

    migrations_table = f"`{database}`.schema_migrations"
    client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {migrations_table}
        (
            version UInt32,
            applied_at DateTime64(6, 'UTC') DEFAULT now64(6, 'UTC')
        )
        ENGINE = MergeTree
        ORDER BY version
        """
    )
    result = client.query(f"SELECT max(version) FROM {migrations_table}")
    if not result.result_set or not result.result_set[0]:
        raise RuntimeError("ClickHouse did not return the schema version")
    current_version_value = result.result_set[0][0]
    if current_version_value is None:
        current_version = 0
    elif isinstance(current_version_value, int):
        current_version = current_version_value
    else:
        raise RuntimeError(
            f"ClickHouse returned an invalid schema version: {current_version_value!r}"
        )

    latest_version = _MIGRATIONS[-1].version
    if current_version > latest_version:
        raise RuntimeError(
            f"ClickHouse schema version {current_version} is newer than supported "
            f"version {latest_version}"
        )

    for migration in _MIGRATIONS:
        if migration.version <= current_version:
            continue
        if migration.version != current_version + 1:
            raise RuntimeError(
                f"ClickHouse schema migration sequence is missing version "
                f"{current_version + 1}"
            )

        for statement in migration.statements:
            client.command(statement.format(database=database))
        if migration.version == 5:
            copy_historical_tables_by_year(client, database)
        client.insert(
            "schema_migrations",
            [(migration.version,)],
            column_names=["version"],
            database=database,
        )
        current_version = migration.version
