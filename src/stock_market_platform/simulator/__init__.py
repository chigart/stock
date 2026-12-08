"""Standalone deterministic historical trading simulation engine."""

from stock_market_platform.simulator.dataset import (
    HistoricalMarketData,
    inspect_gold_dataset,
    load_gold_market_data,
)
from stock_market_platform.simulator.engine import (
    HistoricalSimulation,
    SimulationStateError,
)
from stock_market_platform.simulator.models import (
    DailyBar,
    DatasetInspection,
    Execution,
    Instrument,
    InstrumentCoverage,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    PortfolioSnapshot,
    Position,
    SessionResult,
    SimulationConfig,
    SimulationMetrics,
    SimulationStatus,
)

__all__ = [
    "DailyBar",
    "DatasetInspection",
    "Execution",
    "HistoricalMarketData",
    "HistoricalSimulation",
    "Instrument",
    "InstrumentCoverage",
    "Order",
    "OrderSide",
    "OrderStatus",
    "OrderType",
    "PortfolioSnapshot",
    "Position",
    "SessionResult",
    "SimulationConfig",
    "SimulationMetrics",
    "SimulationStateError",
    "SimulationStatus",
    "load_gold_market_data",
    "inspect_gold_dataset",
]
