from collections.abc import Mapping, Sequence

from stock_market_platform.clickhouse.schema import QueryResult
from stock_market_platform.historical.marts import (
    MART_TABLES,
    mart_row_count_metrics,
    refresh_marts,
)


class _QueryResult:
    def __init__(self, rows: Sequence[Sequence[object]]) -> None:
        self.result_set = rows


class _FakeMartsClient:
    def __init__(self) -> None:
        self.commands: list[str] = []

    def command(self, command: str) -> object:
        self.commands.append(command)
        return "ok"

    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult:
        assert parameters is None
        if query.startswith("SELECT count()"):
            return _QueryResult([(12,)])
        assert query.strip().startswith("SELECT DISTINCT toYear(trade_date)")
        assert "FROM core_fact_daily_bars_yearly FINAL" not in query
        return _QueryResult([(2020,), (2021,)])


def test_refresh_marts_writes_clickhouse_products_from_core() -> None:
    client = _FakeMartsClient()

    marts = refresh_marts(client)

    assert marts == MART_TABLES
    assert len(client.commands) == 5
    assert "INSERT INTO mart_daily_market_performance_yearly" in client.commands[0]
    assert "INSERT INTO mart_daily_trading_volume_yearly" in client.commands[1]
    assert "INSERT INTO mart_instrument_performance" in client.commands[4]
    assert "average_intraday_return_pct" in client.commands[0]
    assert "sum(close * volume) AS dollar_volume" in client.commands[1]
    assert "period_return_pct" in client.commands[4]
    assert "argMin(year_first_open, year_first_date)" in client.commands[4]
    assert all(
        "trade_date < toDate('2021-01-01')" in command
        for command in (client.commands[0], client.commands[1], client.commands[4])
    )
    assert all(
        "trade_date < toDate('2022-01-01')" in command
        for command in (client.commands[2], client.commands[3], client.commands[4])
    )
    assert "UNION ALL" in client.commands[4]


def test_mart_row_count_metrics_aggregate_actual_rows() -> None:
    metrics = mart_row_count_metrics(_FakeMartsClient())

    assert metrics == {
        "files_processed": 3.0,
        "rows_processed": 36.0,
        "rows_written": 36.0,
    }
