"""ClickHouse table repartition migration for historical market data."""

from collections.abc import Sequence
from typing import Protocol


class _QueryResult(Protocol):
    @property
    def result_set(self) -> Sequence[Sequence[object]]: ...


class _MigrationClient(Protocol):
    def command(self, cmd: str) -> object: ...

    def query(self, query: str) -> _QueryResult: ...


MIGRATION_5_PREPARE_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS `{database}`.historical_daily_bars_yearly
    (
        dataset_root String,
        source_file String,
        source_row UInt64,
        trade_date Date,
        symbol LowCardinality(String),
        category LowCardinality(String),
        open Decimal(76, 38),
        high Decimal(76, 38),
        low Decimal(76, 38),
        close Decimal(76, 38),
        volume Decimal(38, 0),
        adjusted_close Nullable(Decimal(76, 38))
    )
    ENGINE = ReplacingMergeTree
    PARTITION BY toYear(trade_date)
    ORDER BY (trade_date, dataset_root, source_file, source_row)
    """,
    """
    CREATE TABLE IF NOT EXISTS `{database}`.staging_historical_bars_yearly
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
        open Decimal(76, 38),
        high Decimal(76, 38),
        low Decimal(76, 38),
        close Decimal(76, 38),
        volume Decimal(38, 0),
        adjusted_close Nullable(Decimal(76, 38)),
        loaded_at DateTime64(6, 'UTC')
    )
    ENGINE = ReplacingMergeTree(loaded_at)
    PARTITION BY toYear(trade_date)
    ORDER BY
        (source_dataset, category, instrument_key, trade_date, source_file, source_row)
    """,
    """
    CREATE TABLE IF NOT EXISTS `{database}`.core_fact_daily_bars_yearly
    (
        instrument_key FixedString(64),
        source_dataset LowCardinality(String),
        dataset_version String,
        source_file String,
        source_row UInt64,
        symbol LowCardinality(String),
        category LowCardinality(String),
        trade_date Date,
        open Decimal(76, 38),
        high Decimal(76, 38),
        low Decimal(76, 38),
        close Decimal(76, 38),
        volume Decimal(38, 0),
        adjusted_close Nullable(Decimal(76, 38)),
        loaded_at DateTime64(6, 'UTC')
    )
    ENGINE = ReplacingMergeTree(loaded_at)
    PARTITION BY toYear(trade_date)
    ORDER BY
        (instrument_key, trade_date, source_dataset, source_file, source_row)
    """,
    """
    CREATE TABLE IF NOT EXISTS `{database}`.mart_daily_market_performance_yearly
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
        dollar_volume Decimal(76, 38),
        generated_at DateTime64(6, 'UTC')
    )
    ENGINE = ReplacingMergeTree(generated_at)
    PARTITION BY toYear(trade_date)
    ORDER BY (source_dataset, category, trade_date)
    """,
    """
    CREATE TABLE IF NOT EXISTS `{database}`.mart_daily_trading_volume_yearly
    (
        instrument_key FixedString(64),
        trade_date Date,
        source_dataset LowCardinality(String),
        category LowCardinality(String),
        symbol LowCardinality(String),
        volume Decimal(38, 0),
        dollar_volume Decimal(76, 38),
        generated_at DateTime64(6, 'UTC')
    )
    ENGINE = ReplacingMergeTree(generated_at)
    PARTITION BY toYear(trade_date)
    ORDER BY (instrument_key, trade_date)
    """,
)

MIGRATION_5_TABLE_COPIES = (
    ("historical_daily_bars", "historical_daily_bars_yearly"),
    ("staging_historical_bars", "staging_historical_bars_yearly"),
    ("core_fact_daily_bars", "core_fact_daily_bars_yearly"),
    (
        "mart_daily_market_performance",
        "mart_daily_market_performance_yearly",
    ),
    ("mart_daily_trading_volume", "mart_daily_trading_volume_yearly"),
)


def _copy_table_by_year(
    client: _MigrationClient,
    database: str,
    source_table: str,
    target_table: str,
) -> None:
    result = client.query(
        f"""
        SELECT minOrNull(toYear(trade_date)), maxOrNull(toYear(trade_date))
        FROM `{database}`.`{source_table}`
        """
    )
    if not result.result_set or len(result.result_set[0]) != 2:
        raise RuntimeError(
            f"ClickHouse returned an invalid year range for {source_table}"
        )
    first_year, last_year = result.result_set[0]
    if first_year is None and last_year is None:
        return
    if (
        type(first_year) is not int
        or type(last_year) is not int
        or first_year < 1
        or last_year >= 9999
        or first_year > last_year
    ):
        raise RuntimeError(
            f"ClickHouse returned an invalid year range for {source_table}"
        )

    for year in range(first_year, last_year + 1):
        next_year = year + 1
        client.command(
            f"""
            INSERT INTO `{database}`.`{target_table}`
            SELECT * FROM `{database}`.`{source_table}`
            WHERE trade_date >= toDate('{year}-01-01')
              AND trade_date < toDate('{next_year}-01-01')
            """
        )


def copy_historical_tables_by_year(
    client: _MigrationClient,
    database: str,
) -> None:
    for source_table, target_table in MIGRATION_5_TABLE_COPIES:
        _copy_table_by_year(client, database, source_table, target_table)
