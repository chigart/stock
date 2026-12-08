"""Reproducible simulation performance calculations."""

from decimal import Decimal, localcontext
from typing import Iterable

from stock_market_platform.simulator.models import PortfolioSnapshot, SimulationMetrics

ZERO = Decimal("0")


def calculate_metrics(
    snapshots: Iterable[PortfolioSnapshot],
    *,
    starting_equity: Decimal,
    benchmark_return: Decimal | None = None,
) -> SimulationMetrics:
    """Calculate cumulative return, maximum drawdown, and optional excess return."""
    with localcontext() as context:
        context.prec = 100
        history = tuple(snapshots)
        ending_equity = history[-1].equity if history else starting_equity
        peak = starting_equity
        maximum_drawdown = ZERO
        for snapshot in history:
            peak = max(peak, snapshot.equity)
            if peak > 0:
                maximum_drawdown = max(
                    maximum_drawdown,
                    (peak - snapshot.equity) / peak,
                )
        total_return = ending_equity / starting_equity - Decimal("1")
        return SimulationMetrics(
            starting_equity=starting_equity,
            ending_equity=ending_equity,
            total_return=total_return,
            maximum_drawdown=maximum_drawdown,
            benchmark_return=benchmark_return,
            excess_return=(
                total_return - benchmark_return
                if benchmark_return is not None
                else None
            ),
            completed_sessions=len(history),
        )
