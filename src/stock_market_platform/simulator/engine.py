"""Deterministic daily-bar simulation and order execution lifecycle."""

from collections.abc import Mapping
from datetime import date
from decimal import Decimal, localcontext
from types import MappingProxyType

from stock_market_platform.simulator.dataset import (
    HistoricalMarketData,
    pre_session_history_start,
)
from stock_market_platform.simulator.metrics import calculate_metrics
from stock_market_platform.simulator.models import (
    DailyBar,
    Execution,
    Instrument,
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
from stock_market_platform.simulator.portfolio import Portfolio

ZERO = Decimal("0")
SLIPPAGE_DIVISOR = Decimal("10000")


class SimulationStateError(RuntimeError):
    """Raised when an operation is not valid for the simulation lifecycle."""


class HistoricalSimulation:
    """In-memory deterministic simulation driven by completed daily bars."""

    def __init__(
        self,
        config: SimulationConfig,
        market_data: HistoricalMarketData,
    ) -> None:
        required = set(config.instrument_keys)
        if config.benchmark_instrument_key is not None:
            required.add(config.benchmark_instrument_key)
        missing = sorted(required - market_data.instruments.keys())
        if missing:
            raise ValueError(f"Market data is missing instruments: {', '.join(missing)}")
        self.config = config
        self._market_data = market_data
        self._sessions = tuple(
            session
            for session in market_data.sessions
            if config.start_date <= session <= config.end_date
        )
        if not self._sessions:
            raise ValueError("No market sessions fall within the simulation range")
        for key in config.instrument_keys:
            if not any(
                market_data.bar_for(key, session) is not None
                for session in self._sessions
            ):
                raise ValueError(f"Instrument {key} has no bars in the simulation range")
        self.status = SimulationStatus.CREATED
        self.current_date: date | None = None
        self._session_index = -1
        self._portfolio = Portfolio(config.starting_cash)
        self._orders: dict[str, Order] = {}
        self._executions: list[Execution] = []
        self._snapshots: list[PortfolioSnapshot] = []
        self._benchmark_first_close: Decimal | None = None
        self._benchmark_last_close: Decimal | None = None
        self._next_order_id = 1
        self._next_execution_id = 1

    @property
    def orders(self) -> tuple[Order, ...]:
        return tuple(self._orders.values())

    @property
    def executions(self) -> tuple[Execution, ...]:
        return tuple(self._executions)

    @property
    def snapshots(self) -> tuple[PortfolioSnapshot, ...]:
        return tuple(self._snapshots)

    @property
    def positions(self) -> tuple[Position, ...]:
        return self._portfolio.positions

    @property
    def instruments(self) -> tuple[Instrument, ...]:
        """Metadata for the configured instruments in their configured order."""
        return tuple(self._market_data.instruments[key] for key in self.config.instrument_keys)

    @property
    def current_market_data(self) -> Mapping[str, DailyBar]:
        """Bars for the current completed session, never future sessions."""
        if self.current_date is None:
            return MappingProxyType({})
        return MappingProxyType(
            {
                key: bar
                for key, bar in self._market_data.bars_on(self.current_date).items()
                if key in self.config.instrument_keys
            }
        )

    @property
    def daily_returns(self) -> Mapping[str, Decimal | None]:
        """Return changes between the latest and previous market sessions."""
        if self.current_date is None:
            return MappingProxyType(
                {key: None for key in self.config.instrument_keys}
            )

        sessions = tuple(
            session
            for session in self._market_data.sessions
            if session <= self.current_date
        )
        if len(sessions) < 2:
            return MappingProxyType(
                {key: None for key in self.config.instrument_keys}
            )
        previous_session, current_session = sessions[-2:]
        previous_bars = self._market_data.bars_on(previous_session)
        current_bars = self._market_data.bars_on(current_session)

        return MappingProxyType(
            {
                key: (
                    current_bars[key].close / previous_bars[key].close - Decimal("1")
                    if (
                        key in current_bars
                        and key in previous_bars
                        and previous_bars[key].close != ZERO
                    )
                    else None
                )
                for key in self.config.instrument_keys
            }
        )

    def market_history(self, instrument_key: str) -> tuple[DailyBar, ...]:
        """Return observed bars for an instrument, bounded by the simulation clock."""
        if instrument_key not in self.config.instrument_keys:
            raise ValueError(f"Instrument {instrument_key} is not in this simulation")
        if self.current_date is None:
            return ()
        return tuple(
            bar
            for session in self._market_data.sessions
            if (
                pre_session_history_start(self.config.start_date)
                <= session
                <= self.current_date
            )
            if (bar := self._market_data.bar_for(instrument_key, session)) is not None
        )

    def start(self) -> None:
        if self.status != SimulationStatus.CREATED:
            raise SimulationStateError("Only a created simulation can be started")
        self.status = SimulationStatus.RUNNING

    def pause(self) -> None:
        if self.status != SimulationStatus.RUNNING:
            raise SimulationStateError("Only a running simulation can be paused")
        self.status = SimulationStatus.PAUSED

    def resume(self) -> None:
        if self.status != SimulationStatus.PAUSED:
            raise SimulationStateError("Only a paused simulation can be resumed")
        self.status = SimulationStatus.RUNNING

    def submit_order(
        self,
        *,
        instrument_key: str,
        side: OrderSide,
        order_type: OrderType,
        quantity: int,
        limit_price: Decimal | None = None,
    ) -> Order:
        if self.status != SimulationStatus.RUNNING:
            raise SimulationStateError("Orders can only be submitted while running")
        try:
            side = OrderSide(side)
            order_type = OrderType(order_type)
        except ValueError as error:
            raise ValueError(f"Unsupported order side or type: {error}") from error
        order_id = f"ORD-{self._next_order_id:08d}"
        self._next_order_id += 1
        eligible_index = self._session_index + 1
        submitted_at = self.current_date
        eligible_on = (
            self._sessions[eligible_index]
            if eligible_index < len(self._sessions)
            else None
        )
        reason = self._order_rejection_reason(
            instrument_key=instrument_key,
            side=side,
            order_type=order_type,
            quantity=quantity,
            limit_price=limit_price,
            eligible_on=eligible_on,
        )
        order = Order(
            order_id=order_id,
            instrument_key=instrument_key,
            side=side,
            order_type=order_type,
            quantity=quantity,
            limit_price=(
                limit_price
                if limit_price is None or limit_price.is_finite()
                else None
            ),
            status=OrderStatus.REJECTED if reason else OrderStatus.PENDING,
            submitted_at=submitted_at,
            eligible_on=eligible_on,
            reason=reason,
        )
        self._orders[order_id] = order
        return order

    def _order_rejection_reason(
        self,
        *,
        instrument_key: str,
        side: OrderSide,
        order_type: OrderType,
        quantity: int,
        limit_price: Decimal | None,
        eligible_on: date | None,
    ) -> str | None:
        if instrument_key not in self.config.instrument_keys:
            return "instrument is not in the allowed universe"
        if quantity <= 0:
            return "quantity must be a positive whole number"
        if (
            self.config.maximum_order_quantity is not None
            and quantity > self.config.maximum_order_quantity
        ):
            return "quantity exceeds the configured order limit"
        if order_type == OrderType.LIMIT and (
            limit_price is None
            or not limit_price.is_finite()
            or limit_price <= ZERO
        ):
            return "limit orders require a positive limit price"
        if order_type == OrderType.MARKET and limit_price is not None:
            return "market orders must not specify a limit price"
        if eligible_on is None:
            return "no future market session remains for execution"
        if side == OrderSide.SELL:
            available = self._portfolio.available_quantity(instrument_key)
            reserved = sum(
                order.quantity
                for order in self._orders.values()
                if order.status == OrderStatus.PENDING
                and order.instrument_key == instrument_key
                and order.side == OrderSide.SELL
            )
            if quantity > available - reserved:
                return "insufficient available holdings"
        elif side == OrderSide.BUY:
            estimate = self._estimated_buy_cost(
                instrument_key=instrument_key,
                order_type=order_type,
                quantity=quantity,
                limit_price=limit_price,
            )
            if estimate is not None:
                reserved = sum(
                    (
                        self._estimated_buy_cost(
                            instrument_key=order.instrument_key,
                            order_type=order.order_type,
                            quantity=order.quantity,
                            limit_price=order.limit_price,
                        )
                        or ZERO
                    )
                    for order in self._orders.values()
                    if order.status == OrderStatus.PENDING
                    and order.side == OrderSide.BUY
                )
                if estimate + reserved > self._portfolio.cash:
                    return "estimated order cost exceeds available cash"
        return None

    def _estimated_buy_cost(
        self,
        *,
        instrument_key: str,
        order_type: OrderType,
        quantity: int,
        limit_price: Decimal | None,
    ) -> Decimal | None:
        with localcontext() as context:
            context.prec = 100
            if order_type == OrderType.LIMIT:
                if limit_price is None:
                    return None
                estimated_price = limit_price
            else:
                observed_price = self._portfolio.last_price(instrument_key)
                if observed_price is None:
                    return None
                estimated_price = observed_price * (
                    Decimal("1") + self.config.slippage_bps / SLIPPAGE_DIVISOR
                )
            return estimated_price * quantity + self.config.transaction_fee

    def cancel_order(self, order_id: str) -> Order:
        if self.status not in (SimulationStatus.RUNNING, SimulationStatus.PAUSED):
            raise SimulationStateError("Orders can only be cancelled before finish")
        try:
            order = self._orders[order_id]
        except KeyError as error:
            raise ValueError(f"Unknown order: {order_id}") from error
        if order.status != OrderStatus.PENDING:
            raise ValueError(f"Order {order_id} is not pending")
        cancelled = order.model_copy(
            update={"status": OrderStatus.CANCELLED, "reason": "cancelled by user"}
        )
        self._orders[order_id] = cancelled
        return cancelled

    def advance(self) -> SessionResult:
        if self.status != SimulationStatus.RUNNING:
            raise SimulationStateError("Only a running simulation can advance")
        next_index = self._session_index + 1
        if next_index >= len(self._sessions):
            self.finish()
            raise SimulationStateError("No market sessions remain")
        trade_date = self._sessions[next_index]
        self._session_index = next_index
        self.current_date = trade_date
        bars = self._market_data.bars_on(trade_date)
        executions_before = len(self._executions)
        self._execute_eligible_orders(trade_date, bars)

        if self.config.benchmark_instrument_key is not None:
            benchmark_bar = bars.get(self.config.benchmark_instrument_key)
            if benchmark_bar is not None:
                if self._benchmark_first_close is None:
                    self._benchmark_first_close = benchmark_bar.close
                self._benchmark_last_close = benchmark_bar.close

        tradable_bars = {
            key: bars[key]
            for key in self.config.instrument_keys
            if key in bars
        }
        missing = tuple(sorted(set(self.config.instrument_keys) - tradable_bars.keys()))
        snapshot = self._portfolio.mark_to_market(
            trade_date,
            tradable_bars,
            missing_instruments=missing,
        )
        self._snapshots.append(snapshot)
        if next_index == len(self._sessions) - 1:
            self.finish()
        return SessionResult(
            snapshot=snapshot,
            executions=tuple(self._executions[executions_before:]),
        )

    def _execute_eligible_orders(
        self,
        trade_date: date,
        bars: Mapping[str, DailyBar],
    ) -> None:
        for order_id, order in tuple(self._orders.items()):
            if (
                order.status != OrderStatus.PENDING
                or order.eligible_on is None
                or order.eligible_on > trade_date
            ):
                continue
            bar = bars.get(order.instrument_key)
            if bar is None:
                continue
            fill = self._execution_price(order, bar)
            if fill is None:
                continue
            price, reference_price = fill
            with localcontext() as context:
                context.prec = 100
                slippage = abs(price - reference_price) * order.quantity
            execution = Execution(
                execution_id=f"EXE-{self._next_execution_id:08d}",
                order_id=order_id,
                instrument_key=order.instrument_key,
                executed_at=trade_date,
                side=order.side,
                quantity=order.quantity,
                price=price,
                fee=self.config.transaction_fee,
                slippage=slippage,
            )
            try:
                self._portfolio.apply_execution(execution)
            except ValueError as error:
                self._orders[order_id] = order.model_copy(
                    update={"status": OrderStatus.REJECTED, "reason": str(error)}
                )
                continue
            self._next_execution_id += 1
            self._executions.append(execution)
            self._orders[order_id] = order.model_copy(
                update={
                    "status": OrderStatus.FILLED,
                    "filled_quantity": order.quantity,
                    "fill_price": price,
                    "fees_paid": execution.fee,
                    "reason": None,
                }
            )

    def _execution_price(
        self,
        order: Order,
        bar: DailyBar,
    ) -> tuple[Decimal, Decimal] | None:
        with localcontext() as context:
            context.prec = 100
            open_price = bar.open
            reference = open_price
            limit_price = order.limit_price
            if order.order_type == OrderType.LIMIT:
                if limit_price is None:
                    return None
                if order.side == OrderSide.BUY:
                    if open_price <= limit_price:
                        reference = open_price
                    elif bar.low <= limit_price:
                        reference = limit_price
                    else:
                        return None
                elif order.side == OrderSide.SELL:
                    if open_price >= limit_price:
                        reference = open_price
                    elif bar.high >= limit_price:
                        reference = limit_price
                else:
                    return None
            slippage_rate = self.config.slippage_bps / SLIPPAGE_DIVISOR
            if order.side == OrderSide.BUY:
                price = reference * (Decimal("1") + slippage_rate)
                if order.order_type == OrderType.LIMIT:
                    assert limit_price is not None
                    price = min(price, limit_price)
            else:
                price = reference * (Decimal("1") - slippage_rate)
                if order.order_type == OrderType.LIMIT:
                    assert limit_price is not None
                    price = max(price, limit_price)
            return (price, reference) if price > ZERO else None

    def finish(self) -> None:
        if self.status == SimulationStatus.FINISHED:
            return
        if self.status not in (
            SimulationStatus.CREATED,
            SimulationStatus.RUNNING,
            SimulationStatus.PAUSED,
        ):
            raise SimulationStateError("Simulation cannot be finished from this state")
        for order_id, order in tuple(self._orders.items()):
            if order.status == OrderStatus.PENDING:
                self._orders[order_id] = order.model_copy(
                    update={
                        "status": OrderStatus.CANCELLED,
                        "reason": "simulation finished before execution",
                    }
                )
        self.status = SimulationStatus.FINISHED

    @property
    def metrics(self) -> SimulationMetrics:
        benchmark_return = None
        if (
            self._benchmark_first_close is not None
            and self._benchmark_last_close is not None
        ):
            with localcontext() as context:
                context.prec = 100
                benchmark_return = (
                    self._benchmark_last_close / self._benchmark_first_close
                    - Decimal("1")
                )
        return calculate_metrics(
            self._snapshots,
            starting_equity=self.config.starting_cash,
            benchmark_return=benchmark_return,
        )
