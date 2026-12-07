"""Streaming CSV normalization and row-level data-quality findings."""

import csv
from collections.abc import Iterator
from decimal import Decimal, InvalidOperation
from pathlib import Path

from stock_market_platform.historical.models import (
    DataQualityIssue,
    DatasetInventory,
    HistoricalDailyBar,
    NormalizedRowResult,
)
from stock_market_platform.historical.schema import parse_trade_date, resolve_columns

_PRICE_FIELDS = ("open", "high", "low", "close")
_NUMERIC_FIELDS = (*_PRICE_FIELDS, "volume", "adjusted_close")


def _quality_issue(
    code: str, message: str, field: str | None = None
) -> DataQualityIssue:
    return DataQualityIssue(code=code, message=message, field=field)


def _parse_number(
    value: str | None,
    field: str,
    issues: list[DataQualityIssue],
) -> Decimal | None:
    if value is None or not value.strip():
        if field == "adjusted_close":
            return None
        issues.append(_quality_issue("missing_value", f"{field} is required", field))
        return None
    try:
        number = Decimal(value.strip())
    except InvalidOperation:
        issues.append(
            _quality_issue("invalid_number", f"{field} is not numeric", field)
        )
        return None
    if not number.is_finite():
        issues.append(
            _quality_issue("invalid_number", f"{field} must be finite", field)
        )
        return None
    if field == "volume":
        if number < 0:
            issues.append(
                _quality_issue("invalid_volume", "volume must be nonnegative", field)
            )
            return None
        if number != number.to_integral_value():
            issues.append(
                _quality_issue("invalid_volume", "volume must be a whole number", field)
            )
            return None
    elif number <= 0:
        issues.append(
            _quality_issue("invalid_price", f"{field} must be positive", field)
        )
        return None
    return number


def _values_for_row(
    row: list[str],
    columns: tuple[str, ...],
    resolved: dict[str, str],
) -> dict[str, str | None]:
    values: dict[str, str | None] = {}
    for canonical, source_name in resolved.items():
        index = columns.index(source_name)
        values[canonical] = row[index] if index < len(row) else None
    return values


def _normalize_row(
    row: list[str],
    *,
    columns: tuple[str, ...],
    resolved: dict[str, str],
    relative_path: str,
    category: str,
    symbol: str,
    source_row: int,
) -> NormalizedRowResult:
    issues: list[DataQualityIssue] = []
    if len(row) != len(columns):
        issues.append(
            _quality_issue(
                "row_width",
                f"expected {len(columns)} columns, found {len(row)}",
            )
        )
    values = _values_for_row(row, columns, resolved)
    ticker = values.get("ticker")
    record_symbol = (symbol if ticker is None else ticker).strip().upper()
    if not record_symbol:
        issues.append(_quality_issue("missing_symbol", "ticker is required", "ticker"))

    try:
        trade_date = parse_trade_date(values.get("date") or "")
    except ValueError as error:
        trade_date = None
        issues.append(_quality_issue("invalid_date", str(error), "date"))

    numbers = {
        field: _parse_number(values.get(field), field, issues)
        for field in _NUMERIC_FIELDS
    }

    open_price = numbers["open"]
    high_price = numbers["high"]
    low_price = numbers["low"]
    close_price = numbers["close"]
    if (
        open_price is not None
        and high_price is not None
        and low_price is not None
        and close_price is not None
    ):
        if high_price < max(open_price, low_price, close_price):
            issues.append(
                _quality_issue(
                    "invalid_ohlc",
                    "high must be greater than or equal to open, low, and close",
                    "high",
                )
            )
        if low_price > min(open_price, high_price, close_price):
            issues.append(
                _quality_issue(
                    "invalid_ohlc",
                    "low must be less than or equal to open, high, and close",
                    "low",
                )
            )

    bar = None
    if (
        not issues
        and trade_date is not None
        and open_price is not None
        and high_price is not None
        and low_price is not None
        and close_price is not None
        and numbers["volume"] is not None
    ):
        bar = HistoricalDailyBar(
            trade_date=trade_date,
            symbol=record_symbol,
            category=category,
            open=open_price,
            high=high_price,
            low=low_price,
            close=close_price,
            volume=numbers["volume"],
            adjusted_close=numbers["adjusted_close"],
            source_file=relative_path,
            source_row=source_row,
        )
    return NormalizedRowResult(
        source_file=relative_path,
        symbol=record_symbol,
        source_row=source_row,
        bar=bar,
        source_columns=columns,
        source_values=tuple(row),
        issues=tuple(issues),
    )


def _iter_file_records(
    inventory: DatasetInventory, relative_path: str, category: str, symbol: str
) -> Iterator[NormalizedRowResult]:
    path = Path(inventory.root) / relative_path
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        header = next(reader, None)
        columns = tuple(header or ())
        resolved, missing, duplicates = resolve_columns(columns)
        schema_issues: list[DataQualityIssue] = []
        if not columns:
            schema_issues.append(
                _quality_issue("empty_file", "CSV file has no header row")
            )
        if missing:
            schema_issues.append(
                _quality_issue(
                    "missing_columns",
                    f"required columns are missing: {', '.join(missing)}",
                )
            )
        if duplicates:
            schema_issues.append(
                _quality_issue(
                    "duplicate_columns",
                    f"source columns map more than once to: {', '.join(duplicates)}",
                )
            )
        if schema_issues:
            yield NormalizedRowResult(
                source_file=relative_path,
                symbol=symbol,
                source_row=None,
                bar=None,
                source_columns=columns,
                issues=tuple(schema_issues),
            )
            return

        for source_row, row in enumerate(reader, start=2):
            yield _normalize_row(
                row,
                columns=columns,
                resolved=resolved,
                relative_path=relative_path,
                category=category,
                symbol=symbol,
                source_row=source_row,
            )


def normalize_source_record(
    *,
    source_columns: tuple[str, ...],
    source_values: tuple[str, ...],
    relative_path: str,
    category: str,
    symbol: str,
    source_row: int,
) -> NormalizedRowResult:
    """Normalize one preserved Bronze row using its original CSV header."""
    resolved, missing, duplicates = resolve_columns(source_columns)
    if missing or duplicates:
        issues: list[DataQualityIssue] = []
        if missing:
            issues.append(
                _quality_issue(
                    "missing_columns",
                    f"required columns are missing: {', '.join(missing)}",
                )
            )
        if duplicates:
            issues.append(
                _quality_issue(
                    "duplicate_columns",
                    f"source columns map more than once to: {', '.join(duplicates)}",
                )
            )
        return NormalizedRowResult(
            source_file=relative_path,
            symbol=symbol,
            source_row=source_row,
            bar=None,
            source_columns=source_columns,
            source_values=source_values,
            issues=tuple(issues),
        )

    return _normalize_row(
        list(source_values),
        columns=source_columns,
        resolved=resolved,
        relative_path=relative_path,
        category=category,
        symbol=symbol,
        source_row=source_row,
    )


def iter_normalized_records(
    inventory: DatasetInventory,
) -> Iterator[NormalizedRowResult]:
    """Yield each source row as a bar or explicit validation findings."""
    for file in inventory.files:
        yield from _iter_file_records(
            inventory,
            file.relative_path,
            file.category,
            file.symbol,
        )
