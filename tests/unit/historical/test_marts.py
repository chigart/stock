from collections.abc import Mapping, Sequence

from stock_market_platform.clickhouse.schema import QueryResult
from stock_market_platform.historical.marts import MART_TABLES, refresh_marts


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
        assert "FROM core_fact_daily_bars_yearly FINAL" in query
        return _QueryResult([(2020,)])


def test_refresh_marts_writes_clickhouse_products_from_core() -> None:
    client = _FakeMartsClient()

    marts = refresh_marts(client)

    assert marts == MART_TABLES
    assert len(client.commands) == 3
    assert "INSERT INTO mart_daily_market_performance_yearly" in client.commands[0]
    assert "INSERT INTO mart_daily_trading_volume_yearly" in client.commands[1]
    assert "INSERT INTO mart_instrument_performance" in client.commands[2]
    assert "average_intraday_return_pct" in client.commands[0]
    assert "sum(close * volume) AS dollar_volume" in client.commands[1]
    assert "period_return_pct" in client.commands[2]
    assert all(
        "trade_date < toDate('2021-01-01')" in command
        for command in client.commands[:2]
    )
