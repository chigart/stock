"""Source CSV column aliases and date parsing."""

from datetime import date, datetime

_COLUMN_ALIASES = {
    "date": "date",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "adjustedclose": "adjusted_close",
    "adjclose": "adjusted_close",
    "ticker": "ticker",
}
REQUIRED_COLUMNS = frozenset({"date", "open", "high", "low", "close", "volume"})


def _column_key(value: str) -> str:
    return "".join(character for character in value.casefold() if character.isalnum())


def resolve_columns(
    headers: tuple[str, ...],
) -> tuple[dict[str, str], tuple[str, ...], tuple[str, ...]]:
    resolved: dict[str, str] = {}
    duplicates: list[str] = []
    for header in headers:
        canonical = _COLUMN_ALIASES.get(_column_key(header))
        if canonical is None:
            continue
        if canonical in resolved:
            duplicates.append(canonical)
        else:
            resolved[canonical] = header
    missing = tuple(sorted(REQUIRED_COLUMNS - resolved.keys()))
    return resolved, missing, tuple(sorted(set(duplicates)))


def parse_trade_date(value: str) -> date:
    normalized = value.strip()
    for date_format in ("%d-%m-%Y", "%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(normalized, date_format).date()
        except ValueError:
            continue
    raise ValueError(f"unsupported date value {value!r}")
