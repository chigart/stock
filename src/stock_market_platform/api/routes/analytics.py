"""Bounded read-only endpoints over the ClickHouse analytical marts."""

from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import TypeAlias

from fastapi import APIRouter, Depends, Query, status
from pydantic import TypeAdapter

from stock_market_platform.api.analytics import (
    AnalyticsUnavailable,
    ClickHouseAnalytics,
    get_clickhouse_analytics,
)
from stock_market_platform.api.common import api_error
from stock_market_platform.api.schemas import (
    DailyMarketPerformanceResponse,
    DailyTradingVolumeResponse,
    InstrumentPerformanceResponse,
    PageResponse,
)
from stock_market_platform.api.security import get_current_user

router = APIRouter(
    prefix="/api/v1/analytics",
    tags=["analytics"],
)

_MAX_DATE_RANGE = timedelta(days=365)

_MarketPerformanceRow: TypeAlias = tuple[
    date, str, str, int, int, int, int, Decimal, Decimal, Decimal, datetime
]
_InstrumentPerformanceRow: TypeAlias = tuple[
    str, str, str, str, date, date, Decimal, Decimal, Decimal, int, Decimal, Decimal, Decimal, datetime
]
_TradingVolumeRow: TypeAlias = tuple[
    str, date, str, str, str, Decimal, Decimal, datetime
]
_MARKET_PERFORMANCE_ROW_ADAPTER: TypeAdapter[_MarketPerformanceRow] = TypeAdapter(
    _MarketPerformanceRow
)
_INSTRUMENT_PERFORMANCE_ROW_ADAPTER: TypeAdapter[_InstrumentPerformanceRow] = (
    TypeAdapter(_InstrumentPerformanceRow)
)
_TRADING_VOLUME_ROW_ADAPTER: TypeAdapter[_TradingVolumeRow] = TypeAdapter(
    _TradingVolumeRow
)


def _validate_date_range(start_date: date, end_date: date) -> None:
    if start_date > end_date:
        raise api_error(
            "invalid_range",
            "start_date must be on or before end_date",
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        )
    if end_date - start_date > _MAX_DATE_RANGE:
        raise api_error(
            "range_too_large",
            "Analytics date range cannot exceed 366 calendar days",
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        )


def _query_page(
    analytics: ClickHouseAnalytics,
    *,
    count_query: str,
    items_query: str,
    parameters: dict[str, object],
    limit: int,
    offset: int,
) -> tuple[list[tuple[object, ...]], int]:
    try:
        rows, total = analytics.query_page(
            count_query=count_query,
            items_query=items_query,
            parameters=parameters,
            limit=limit,
            offset=offset,
        )
    except AnalyticsUnavailable as error:
        raise api_error(
            "analytics_unavailable",
            "ClickHouse analytics data is currently unavailable",
            status.HTTP_503_SERVICE_UNAVAILABLE,
        ) from error
    return [tuple(row) for row in rows], total


@router.get(
    "/market-performance",
    response_model=PageResponse[DailyMarketPerformanceResponse],
    dependencies=[Depends(get_current_user)],
)
def market_performance(
    start_date: date,
    end_date: date,
    source_dataset: str | None = Query(default=None, min_length=1, max_length=128),
    category: str | None = Query(default=None, min_length=1, max_length=64),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=100_000),
    analytics: ClickHouseAnalytics = Depends(get_clickhouse_analytics),
) -> PageResponse[DailyMarketPerformanceResponse]:
    _validate_date_range(start_date, end_date)
    filters = [
        "trade_date >= {start_date:Date}",
        "trade_date <= {end_date:Date}",
    ]
    parameters: dict[str, object] = {
        "start_date": start_date,
        "end_date": end_date,
    }
    if source_dataset is not None:
        filters.append("source_dataset = {source_dataset:String}")
        parameters["source_dataset"] = source_dataset
    if category is not None:
        filters.append("category = {category:String}")
        parameters["category"] = category
    where = " AND ".join(filters)
    count_query = (
        f"SELECT count() FROM mart_daily_market_performance_yearly FINAL WHERE {where}"
    )
    items_query = f"""
        SELECT trade_date, source_dataset, category, instrument_count,
               advancing_count, declining_count, unchanged_count,
               average_intraday_return_pct, total_volume, dollar_volume,
               generated_at
        FROM mart_daily_market_performance_yearly FINAL
        WHERE {where}
        ORDER BY trade_date, source_dataset, category
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
    """
    rows, total = _query_page(
        analytics,
        count_query=count_query,
        items_query=items_query,
        parameters=parameters,
        limit=limit,
        offset=offset,
    )
    typed_rows = [_MARKET_PERFORMANCE_ROW_ADAPTER.validate_python(row) for row in rows]
    return PageResponse[DailyMarketPerformanceResponse](
        items=[
            DailyMarketPerformanceResponse(
                trade_date=row[0],
                source_dataset=row[1],
                category=row[2],
                instrument_count=row[3],
                advancing_count=row[4],
                declining_count=row[5],
                unchanged_count=row[6],
                average_intraday_return_pct=row[7],
                total_volume=row[8],
                dollar_volume=row[9],
                generated_at=row[10],
            )
            for row in typed_rows
        ],
        limit=limit,
        offset=offset,
        total=total,
    )


@router.get(
    "/instrument-performance",
    response_model=PageResponse[InstrumentPerformanceResponse],
    dependencies=[Depends(get_current_user)],
)
def instrument_performance(
    instrument_key: str | None = Query(default=None, min_length=1, max_length=64),
    source_dataset: str | None = Query(default=None, min_length=1, max_length=128),
    category: str | None = Query(default=None, min_length=1, max_length=64),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=100_000),
    analytics: ClickHouseAnalytics = Depends(get_clickhouse_analytics),
) -> PageResponse[InstrumentPerformanceResponse]:
    filters: list[str] = []
    parameters: dict[str, object] = {}
    if instrument_key is not None:
        filters.append("instrument_key = {instrument_key:String}")
        parameters["instrument_key"] = instrument_key
    if source_dataset is not None:
        filters.append("source_dataset = {source_dataset:String}")
        parameters["source_dataset"] = source_dataset
    if category is not None:
        filters.append("category = {category:String}")
        parameters["category"] = category
    where = f"WHERE {' AND '.join(filters)}" if filters else ""
    count_query = f"SELECT count() FROM mart_instrument_performance FINAL {where}"
    items_query = f"""
        SELECT instrument_key, source_dataset, category, symbol, first_date,
               last_date, first_open, last_close, period_return_pct, trading_days,
               total_volume, highest_price, lowest_price, generated_at
        FROM mart_instrument_performance FINAL
        {where}
        ORDER BY instrument_key
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
    """
    rows, total = _query_page(
        analytics,
        count_query=count_query,
        items_query=items_query,
        parameters=parameters,
        limit=limit,
        offset=offset,
    )
    typed_rows = [
        _INSTRUMENT_PERFORMANCE_ROW_ADAPTER.validate_python(row) for row in rows
    ]
    return PageResponse[InstrumentPerformanceResponse](
        items=[
            InstrumentPerformanceResponse(
                instrument_key=row[0],
                source_dataset=row[1],
                category=row[2],
                symbol=row[3],
                first_date=row[4],
                last_date=row[5],
                first_open=row[6],
                last_close=row[7],
                period_return_pct=row[8],
                trading_days=row[9],
                total_volume=row[10],
                highest_price=row[11],
                lowest_price=row[12],
                generated_at=row[13],
            )
            for row in typed_rows
        ],
        limit=limit,
        offset=offset,
        total=total,
    )


@router.get(
    "/trading-volume",
    response_model=PageResponse[DailyTradingVolumeResponse],
    dependencies=[Depends(get_current_user)],
)
def trading_volume(
    start_date: date,
    end_date: date,
    instrument_key: str | None = Query(default=None, min_length=1, max_length=64),
    source_dataset: str | None = Query(default=None, min_length=1, max_length=128),
    category: str | None = Query(default=None, min_length=1, max_length=64),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=100_000),
    analytics: ClickHouseAnalytics = Depends(get_clickhouse_analytics),
) -> PageResponse[DailyTradingVolumeResponse]:
    _validate_date_range(start_date, end_date)
    filters = [
        "trade_date >= {start_date:Date}",
        "trade_date <= {end_date:Date}",
    ]
    parameters: dict[str, object] = {
        "start_date": start_date,
        "end_date": end_date,
    }
    if instrument_key is not None:
        filters.append("instrument_key = {instrument_key:String}")
        parameters["instrument_key"] = instrument_key
    if source_dataset is not None:
        filters.append("source_dataset = {source_dataset:String}")
        parameters["source_dataset"] = source_dataset
    if category is not None:
        filters.append("category = {category:String}")
        parameters["category"] = category
    where = " AND ".join(filters)
    count_query = (
        f"SELECT count() FROM mart_daily_trading_volume_yearly FINAL WHERE {where}"
    )
    items_query = f"""
        SELECT instrument_key, trade_date, source_dataset, category, symbol,
               volume, dollar_volume, generated_at
        FROM mart_daily_trading_volume_yearly FINAL
        WHERE {where}
        ORDER BY trade_date, instrument_key
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
    """
    rows, total = _query_page(
        analytics,
        count_query=count_query,
        items_query=items_query,
        parameters=parameters,
        limit=limit,
        offset=offset,
    )
    typed_rows = [_TRADING_VOLUME_ROW_ADAPTER.validate_python(row) for row in rows]
    return PageResponse[DailyTradingVolumeResponse](
        items=[
            DailyTradingVolumeResponse(
                instrument_key=row[0],
                trade_date=row[1],
                source_dataset=row[2],
                category=row[3],
                symbol=row[4],
                volume=row[5],
                dollar_volume=row[6],
                generated_at=row[7],
            )
            for row in typed_rows
        ],
        limit=limit,
        offset=offset,
        total=total,
    )
