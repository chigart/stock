"""Versioned metadata precomputed from the Gold game dataset."""

from datetime import date
from typing import Literal, NamedTuple

from pydantic import BaseModel, ConfigDict, Field

from stock_market_platform.simulator.models import DatasetInspection

GAME_CATALOG_VERSION = 1
MAX_QUICK_START_INSTRUMENTS = 100


class GamePresetDefinition(NamedTuple):
    title: str
    description: str
    start_date: date
    end_date: date


GAME_PRESETS = {
    "dotcom": GamePresetDefinition(
        "Dot-com bubble",
        "Ride the rise and crash of early internet stocks.",
        date(2000, 3, 10),
        date(2002, 10, 9),
    ),
    "financial_crisis": GamePresetDefinition(
        "Global financial crisis",
        "Trade through the 2007–2009 market collapse and recovery.",
        date(2007, 10, 9),
        date(2009, 3, 9),
    ),
    "covid_crash": GamePresetDefinition(
        "COVID-19 crash",
        "Experience the rapid selloff and rebound in 2020.",
        date(2020, 2, 19),
        date(2020, 8, 3),
    ),
}


class PrecompiledGameCatalog(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    catalog_version: Literal[1] = GAME_CATALOG_VERSION
    dataset_path: str = Field(min_length=1)
    dataset_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    dataset_rows: int = Field(ge=0)
    inspection: DatasetInspection | None = None
    preset_rankings: dict[str, tuple[str, ...]]
