"""Versioned, additive ClickHouse schema migrations."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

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
)


def initialize_schema(
    client: ClickHouseConnection,
    database: str = "market_data",
) -> None:
    """Apply pending additive migrations without replacing existing data."""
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
        client.insert(
            "schema_migrations",
            [(migration.version,)],
            column_names=["version"],
            database=database,
        )
        current_version = migration.version
