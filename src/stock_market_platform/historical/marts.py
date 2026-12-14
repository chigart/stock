"""Refresh ClickHouse analytical marts from the historical core fact."""

import logging
from collections.abc import Mapping
from typing import Protocol

from clickhouse_connect.driver.exceptions import ClickHouseError

from stock_market_platform.clickhouse.schema import QueryResult

logger = logging.getLogger(__name__)
_MARKET_TABLE = "mart_daily_market_performance_yearly"
_INSTRUMENT_TABLE = "mart_instrument_performance"
_VOLUME_TABLE = "mart_daily_trading_volume_yearly"
_FACT_TABLE = "core_fact_daily_bars_yearly"
MART_TABLES = (_MARKET_TABLE, _INSTRUMENT_TABLE, _VOLUME_TABLE)


class MartsWarehouseClient(Protocol):
    def command(self, command: str) -> object: ...

    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult: ...


def _trading_years(client: MartsWarehouseClient) -> list[int]:
    result = client.query(
        f"""
        SELECT DISTINCT toYear(trade_date)
        FROM {_FACT_TABLE}
        ORDER BY 1
        """
    )
    years = []
    for row in result.result_set:
        if len(row) != 1 or type(row[0]) is not int or row[0] < 1:
            raise RuntimeError("ClickHouse returned an invalid mart year")
        years.append(row[0])
    return years


def _insert_instrument_mart(
    client: MartsWarehouseClient,
    years: list[int],
) -> None:
    yearly_summaries = []
    for year in years:
        yearly_summaries.append(
            f"""
            SELECT
                instrument_key,
                any(source_dataset) AS source_dataset,
                any(category) AS category,
                any(symbol) AS symbol,
                min(trade_date) AS year_first_date,
                max(trade_date) AS year_last_date,
                argMin(open, trade_date) AS year_first_open,
                argMax(close, trade_date) AS year_last_close,
                count() AS trading_days,
                sum(volume) AS total_volume,
                max(high) AS highest_price,
                min(low) AS lowest_price
            FROM {_FACT_TABLE} FINAL
            WHERE {_year_filter(year)}
            GROUP BY instrument_key
            """
        )

    client.command(
        f"""
        INSERT INTO {_INSTRUMENT_TABLE}
        SELECT
            instrument_key,
            any(source_dataset) AS source_dataset,
            any(category) AS category,
            any(symbol) AS symbol,
            min(year_first_date) AS first_date,
            max(year_last_date) AS last_date,
            argMin(year_first_open, year_first_date) AS first_open,
            argMax(year_last_close, year_last_date) AS last_close,
            CAST(
                (
                    argMax(year_last_close, year_last_date)
                    - argMin(year_first_open, year_first_date)
                ) / argMin(year_first_open, year_first_date) * 100,
                'Decimal(18, 8)'
            ) AS period_return_pct,
            toUInt32(sum(trading_days)) AS trading_days,
            sum(total_volume) AS total_volume,
            max(highest_price) AS highest_price,
            min(lowest_price) AS lowest_price,
            now64(6, 'UTC') AS generated_at
        FROM (
            {" UNION ALL ".join(yearly_summaries)}
        ) AS yearly_summary
        GROUP BY instrument_key
        """
    )


def _year_filter(year: int) -> str:
    return (
        f"trade_date >= toDate('{year}-01-01') "
        f"AND trade_date < toDate('{year + 1}-01-01')"
    )


def _insert_marts(client: MartsWarehouseClient) -> None:
    years = _trading_years(client)
    for year in years:
        date_filter = _year_filter(year)
        client.command(
            f"""
            INSERT INTO {_MARKET_TABLE}
            SELECT
                trade_date,
                source_dataset,
                category,
                toUInt32(uniqExact(instrument_key)) AS instrument_count,
                toUInt32(countIf(close > open)) AS advancing_count,
                toUInt32(countIf(close < open)) AS declining_count,
                toUInt32(countIf(close = open)) AS unchanged_count,
                CAST(avg((close - open) / open * 100), 'Decimal(18, 8)')
                    AS average_intraday_return_pct,
                sum(volume) AS total_volume,
                sum(close * volume) AS dollar_volume,
                now64(6, 'UTC') AS generated_at
            FROM {_FACT_TABLE} FINAL
            WHERE {date_filter}
            GROUP BY trade_date, source_dataset, category
            """
        )
        client.command(
            f"""
            INSERT INTO {_VOLUME_TABLE}
            SELECT
                instrument_key,
                trade_date,
                any(source_dataset) AS source_dataset,
                any(category) AS category,
                any(symbol) AS symbol,
                sum(volume) AS volume_sum,
                sum(close * volume) AS dollar_volume,
                now64(6, 'UTC') AS generated_at
            FROM {_FACT_TABLE} FINAL
            WHERE {date_filter}
            GROUP BY instrument_key, trade_date
            """
        )
    if years:
        _insert_instrument_mart(client, years)


def refresh_marts(client: MartsWarehouseClient) -> tuple[str, ...]:
    """Rebuild the ClickHouse analytical marts from the Core fact."""
    _insert_marts(client)
    logger.info("Historical ClickHouse marts refreshed", extra={"tables": MART_TABLES})
    return MART_TABLES


def mart_row_count_metrics(
    client: MartsWarehouseClient,
    tables: tuple[str, ...] = MART_TABLES,
) -> Mapping[str, float]:
    """Return bounded aggregate row counts without affecting a completed refresh."""
    counts: list[int] = []
    try:
        for table in tables:
            result = client.query(f"SELECT count() FROM {table}")
            if len(result.result_set) != 1 or len(result.result_set[0]) != 1:
                raise RuntimeError(f"ClickHouse returned an invalid row count for {table}")
            count = result.result_set[0][0]
            if type(count) is not int or count < 0:
                raise RuntimeError(f"ClickHouse returned an invalid row count for {table}")
            counts.append(count)
    except (ClickHouseError, OSError, RuntimeError, TimeoutError, ValueError):
        logger.exception("Could not collect ClickHouse mart row-count metrics")
        return {"files_processed": float(len(tables))}

    total_rows = float(sum(counts))
    return {
        "files_processed": float(len(tables)),
        "rows_processed": total_rows,
        "rows_written": total_rows,
    }
