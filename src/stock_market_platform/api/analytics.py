"""Read-only ClickHouse access for historical analytics API routes."""

import logging
from collections.abc import Mapping, Sequence

import clickhouse_connect
from clickhouse_connect.driver.exceptions import ClickHouseError
from fastapi import Request

from stock_market_platform.api.config import ClickHouseReadSettings

logger = logging.getLogger(__name__)


class AnalyticsUnavailable(RuntimeError):
    """Raised when the API cannot query the analytical warehouse."""


class ClickHouseAnalytics:
    def __init__(self, settings: ClickHouseReadSettings | None) -> None:
        self._settings = settings

    def query_page(
        self,
        *,
        count_query: str,
        items_query: str,
        parameters: Mapping[str, object],
        limit: int,
        offset: int,
    ) -> tuple[list[Sequence[object]], int]:
        settings = self._settings
        if settings is None:
            raise AnalyticsUnavailable("ClickHouse API reader is not configured")

        client = None
        try:
            client = clickhouse_connect.get_client(
                host=settings.host,
                port=settings.http_port,
                username=settings.username,
                password=settings.password,
                database=settings.database,
                connect_timeout=settings.connect_timeout_seconds,
                send_receive_timeout=settings.send_receive_timeout_seconds,
            )
            count_result = client.query(count_query, parameters=dict(parameters))
            if (
                len(count_result.result_set) != 1
                or len(count_result.result_set[0]) != 1
                or type(count_result.result_set[0][0]) is not int
            ):
                raise RuntimeError("ClickHouse returned an invalid analytics count")
            total = count_result.result_set[0][0]
            result = client.query(
                items_query,
                parameters={
                    **parameters,
                    "limit": limit,
                    "offset": offset,
                },
            )
            return list(result.result_set), total
        except (ClickHouseError, OSError, TimeoutError) as error:
            logger.exception("ClickHouse analytics query failed")
            raise AnalyticsUnavailable("ClickHouse analytics query failed") from error
        finally:
            if client is not None:
                client.close()


def get_clickhouse_analytics(request: Request) -> ClickHouseAnalytics:
    return request.app.state.clickhouse_analytics
