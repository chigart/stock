"""Cash, position, cost-basis, and valuation accounting."""

from collections.abc import Mapping
from datetime import date
from decimal import Decimal, localcontext

from stock_market_platform.simulator.models import (
    DailyBar,
    Execution,
    OrderSide,
    PortfolioSnapshot,
    Position,
)

ZERO = Decimal("0")


class Portfolio:
    """Mutable portfolio ledger; executions are applied exactly once by the engine."""

    def __init__(self, starting_cash: Decimal) -> None:
        self.starting_cash = starting_cash
        self.cash = starting_cash
        self.realized_pnl = ZERO
        self._positions: dict[str, Position] = {}
        self._last_prices: dict[str, Decimal] = {}
        self._previous_equity = starting_cash

    @property
    def positions(self) -> tuple[Position, ...]:
        return tuple(self._positions[key] for key in sorted(self._positions))

    def available_quantity(self, instrument_key: str) -> int:
        position = self._positions.get(instrument_key)
        return position.quantity if position is not None else 0

    def last_price(self, instrument_key: str) -> Decimal | None:
        return self._last_prices.get(instrument_key)

    def apply_execution(self, execution: Execution) -> None:
        with localcontext() as context:
            context.prec = 100
            gross = execution.price * execution.quantity
            position = self._positions.get(execution.instrument_key)
            if execution.side == OrderSide.BUY:
                total_cost = gross + execution.fee
                if total_cost > self.cash:
                    raise ValueError("execution exceeds available cash")
                old_quantity = position.quantity if position is not None else 0
                old_basis = (
                    position.average_cost * old_quantity
                    if position is not None
                    else ZERO
                )
                new_quantity = old_quantity + execution.quantity
                self._positions[execution.instrument_key] = Position(
                    instrument_key=execution.instrument_key,
                    quantity=new_quantity,
                    average_cost=(old_basis + total_cost) / new_quantity,
                )
                self.cash -= total_cost
            else:
                held_quantity = position.quantity if position is not None else 0
                if execution.quantity > held_quantity:
                    raise ValueError("execution exceeds available holdings")
                assert position is not None
                self.realized_pnl += (
                    gross
                    - execution.fee
                    - position.average_cost * execution.quantity
                )
                remaining = held_quantity - execution.quantity
                self.cash += gross - execution.fee
                if remaining:
                    self._positions[execution.instrument_key] = position.model_copy(
                        update={"quantity": remaining}
                    )
                else:
                    del self._positions[execution.instrument_key]

    def mark_to_market(
        self,
        trade_date: date,
        bars: Mapping[str, DailyBar],
        *,
        missing_instruments: tuple[str, ...] = (),
    ) -> PortfolioSnapshot:
        with localcontext() as context:
            context.prec = 100
            for key, bar in bars.items():
                self._last_prices[key] = bar.close
            market_value = ZERO
            cost_basis = ZERO
            for key, position in self._positions.items():
                price = self._last_prices.get(key)
                if price is None:
                    raise ValueError(
                        f"No market price available to value position {key}"
                    )
                market_value += price * position.quantity
                cost_basis += position.average_cost * position.quantity
            equity = self.cash + market_value
            daily_return = (
                equity / self._previous_equity - Decimal("1")
                if self._previous_equity
                else ZERO
            )
            snapshot = PortfolioSnapshot(
                trade_date=trade_date,
                cash=self.cash,
                market_value=market_value,
                equity=equity,
                realized_pnl=self.realized_pnl,
                unrealized_pnl=market_value - cost_basis,
                daily_return=daily_return,
                missing_instruments=missing_instruments,
                positions=self.positions,
            )
            self._previous_equity = equity
            return snapshot
