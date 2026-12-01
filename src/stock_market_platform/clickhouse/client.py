"""Reusable ClickHouse connection for application and schema operations."""

import re
from collections.abc import Sequence

import clickhouse_connect

from stock_market_platform.clickhouse.schema import (
    ClickHouseConnection,
    QueryResult,
    initialize_schema,
)
from stock_market_platform.config import ClickHouseSettings

_TABLE_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ClickHouseClient:
    def __init__(
        self,
        settings: ClickHouseSettings,
        client: ClickHouseConnection | None = None,
    ) -> None:
        self._settings = settings
        self._client = (
            client
            if client is not None
            else clickhouse_connect.get_client(
                host=settings.host,
                port=settings.http_port,
                username=settings.username,
                password=settings.password,
                database=settings.database,
                connect_timeout=settings.connect_timeout_seconds,
                send_receive_timeout=settings.send_receive_timeout_seconds,
            )
        )

    def initialize_schema(self) -> None:
        initialize_schema(self._client, self._settings.database)

    def query(self, query: str) -> QueryResult:
        return self._client.query(query)

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[object]],
        column_names: Sequence[str],
    ) -> None:
        if not _TABLE_IDENTIFIER_PATTERN.fullmatch(table):
            raise ValueError("ClickHouse table must be a simple SQL identifier")
        self._client.insert(
            table,
            rows,
            column_names=column_names,
            database=self._settings.database,
        )

    def close(self) -> None:
        self._client.close()
