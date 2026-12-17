from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from stock_market_platform.simulator.dataset import load_gold_market_data
from stock_market_platform.simulator.engine import (
    HistoricalSimulation,
    SimulationStateError,
)
from stock_market_platform.simulator.models import (
    OrderSide,
    OrderStatus,
    OrderType,
    SimulationConfig,
    SimulationStatus,
)
from tests.unit.simulator.conftest import make_bar

DAY_ONE = date(2020, 1, 2)
DAY_TWO = date(2020, 1, 3)
DAY_THREE = date(2020, 1, 6)


def _simulation(
    tmp_path: Path,
    gold_writer,
    records: list[dict[str, object]],
    *,
    starting_cash: str = "1000",
    transaction_fee: str = "0",
    slippage_bps: str = "0",
    max_quantity: int | None = None,
    instrument_keys: tuple[str, ...] = ("key-a",),
    simulation_instrument_keys: tuple[str, ...] = ("key-a",),
    benchmark_key: str | None = None,
) -> HistoricalSimulation:
    gold_writer(tmp_path, records)
    data = load_gold_market_data(
        tmp_path,
        instrument_keys=instrument_keys,
        start_date=DAY_ONE,
        end_date=DAY_THREE,
    )
    return HistoricalSimulation(
        SimulationConfig(
            start_date=DAY_ONE,
            end_date=DAY_THREE,
            instrument_keys=simulation_instrument_keys,
            starting_cash=Decimal(starting_cash),
            transaction_fee=Decimal(transaction_fee),
            slippage_bps=Decimal(slippage_bps),
            maximum_order_quantity=max_quantity,
            benchmark_instrument_key=benchmark_key,
        ),
        data,
    )


def test_market_orders_execute_next_session_and_account_for_costs(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar(
                "key-a",
                DAY_ONE,
                open_price="10",
                high="11",
                low="9",
                close="10",
            ),
            make_bar(
                "key-a",
                DAY_TWO,
                open_price="12",
                high="13",
                low="11",
                close="12",
            ),
            make_bar(
                "key-a",
                DAY_THREE,
                open_price="9",
                high="10",
                low="8",
                close="9",
            ),
        ],
        transaction_fee="2",
        slippage_bps="100",
    )
    simulation.start()
    assert simulation.current_market_data == {}
    buy = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        quantity=10,
    )
    assert buy.eligible_on == DAY_ONE

    first = simulation.advance()
    assert first.executions[0].price == Decimal("10.10")
    assert first.snapshot.cash == Decimal("897.00")
    assert first.snapshot.equity == Decimal("997.00")
    assert simulation.current_market_data["key-a"].trade_date == DAY_ONE

    sell = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        quantity=5,
    )
    assert sell.eligible_on == DAY_TWO
    second = simulation.advance()
    assert second.executions[0].price == Decimal("11.88")
    assert second.snapshot.realized_pnl == Decimal("5.90")
    assert second.snapshot.equity == Decimal("1014.40")
    final = simulation.advance()

    assert final.snapshot.equity == Decimal("999.40")
    assert simulation.status == SimulationStatus.FINISHED
    assert simulation.metrics.total_return == Decimal("-0.0006")
    assert simulation.metrics.completed_sessions == 3
    assert tuple(order.status for order in simulation.orders) == (
        OrderStatus.FILLED,
        OrderStatus.FILLED,
    )
    assert len(simulation.executions) == 2
    with pytest.raises(SimulationStateError, match="running"):
        simulation.advance()


def test_multiple_buy_orders_reserve_cash_and_create_each_position(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar("key-a", DAY_ONE, close="10"),
            make_bar(
                "key-b", DAY_ONE, open_price="20", high="22", low="19",
                close="20", category="nyse"
            ),
            make_bar("key-a", DAY_TWO, open_price="10", close="10"),
            make_bar(
                "key-b", DAY_TWO, open_price="20", high="22", low="19",
                close="20", category="nyse"
            ),
            make_bar("key-a", DAY_THREE),
            make_bar("key-b", DAY_THREE, category="nyse"),
        ],
        starting_cash="1000",
        instrument_keys=("key-a", "key-b"),
        simulation_instrument_keys=("key-a", "key-b"),
    )
    simulation.start()
    simulation.advance()

    first_buy = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        quantity=20,
    )
    second_buy = simulation.submit_order(
        instrument_key="key-b",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        quantity=20,
    )
    over_budget = simulation.submit_order(
        instrument_key="key-b",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        quantity=31,
    )

    result = simulation.advance()

    assert first_buy.status == OrderStatus.PENDING
    assert second_buy.status == OrderStatus.PENDING
    assert over_budget.status == OrderStatus.REJECTED
    assert len(result.executions) == 2
    assert {position.instrument_key: position.quantity for position in simulation.positions} == {
        "key-a": 20,
        "key-b": 20,
    }


def test_limit_order_uses_favorable_opening_gap_and_respects_limit(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar("key-a", DAY_ONE, open_price="10", high="12", low="9"),
            make_bar(
                "key-a",
                DAY_TWO,
                open_price="8",
                high="10",
                low="7",
                close="9",
            ),
            make_bar(
                "key-a",
                DAY_THREE,
                open_price="9",
                high="10",
                low="8",
                close="9",
            ),
        ],
        slippage_bps="100",
    )
    simulation.start()
    simulation.advance()
    order = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        quantity=1,
        limit_price=Decimal("9"),
    )

    execution = simulation.advance().executions[0]

    assert order.eligible_on == DAY_TWO
    assert execution.price == Decimal("8.08")
    assert order.limit_price is not None
    assert execution.price <= order.limit_price


def test_rejections_are_explicit_and_never_partially_fill(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar("key-a", DAY_ONE, open_price="10", high="12", low="9"),
            make_bar("key-a", DAY_TWO, open_price="10", high="12", low="9"),
            make_bar("key-a", DAY_THREE, open_price="10", high="12", low="9"),
        ],
        starting_cash="10",
        transaction_fee="1",
        max_quantity=2,
    )
    simulation.start()
    sell = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        quantity=1,
    )
    too_large = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        quantity=3,
    )
    unaffordable = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        quantity=1,
    )

    simulation.advance()

    assert sell.status == OrderStatus.REJECTED
    assert too_large.status == OrderStatus.REJECTED
    assert simulation.orders[2].status == OrderStatus.REJECTED
    rejection_reason = simulation.orders[2].reason
    assert rejection_reason is not None
    assert "cash" in rejection_reason
    assert simulation.orders[2].filled_quantity == 0
    assert simulation.executions == ()
    assert unaffordable.status == OrderStatus.PENDING


def test_missing_instrument_bars_are_reported_and_pause_resume_works(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar("key-a", DAY_ONE),
            make_bar("key-b", DAY_ONE, category="nyse"),
            make_bar("key-b", DAY_TWO, category="nyse"),
            make_bar("key-a", DAY_THREE),
            make_bar("key-b", DAY_THREE, category="nyse"),
        ],
        instrument_keys=("key-a", "key-b"),
    )
    simulation.start()
    simulation.pause()
    with pytest.raises(SimulationStateError, match="running"):
        simulation.advance()
    simulation.resume()
    simulation.advance()
    second = simulation.advance()

    assert second.snapshot.missing_instruments == ("key-a",)
    assert simulation.current_market_data == {}


def test_benchmark_return_and_excess_return_use_observed_closes(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar("key-a", DAY_ONE),
            make_bar(
                "benchmark",
                DAY_ONE,
                open_price="100",
                high="101",
                low="99",
                close="100",
                category="nyse",
            ),
            make_bar("key-a", DAY_TWO),
            make_bar(
                "benchmark",
                DAY_TWO,
                open_price="105",
                high="106",
                low="104",
                close="105",
                category="nyse",
            ),
            make_bar("key-a", DAY_THREE),
            make_bar(
                "benchmark",
                DAY_THREE,
                open_price="110",
                high="111",
                low="109",
                close="110",
                category="nyse",
            ),
        ],
        instrument_keys=("key-a", "benchmark"),
        benchmark_key="benchmark",
    )
    simulation.start()
    while simulation.status == SimulationStatus.RUNNING:
        simulation.advance()

    assert simulation.metrics.benchmark_return == Decimal("0.1")
    assert simulation.metrics.excess_return == Decimal("-0.1")


def test_invalid_limit_is_rejected_and_unfilled_order_expires(
    tmp_path: Path,
    gold_writer,
) -> None:
    simulation = _simulation(
        tmp_path,
        gold_writer,
        [
            make_bar("key-a", DAY_ONE),
            make_bar("key-a", DAY_TWO),
            make_bar("key-a", DAY_THREE),
        ],
    )
    simulation.start()
    invalid = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        quantity=1,
    )
    pending = simulation.submit_order(
        instrument_key="key-a",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        quantity=1,
        limit_price=Decimal("5"),
    )
    while simulation.status == SimulationStatus.RUNNING:
        simulation.advance()

    assert invalid.status == OrderStatus.REJECTED
    invalid_reason = invalid.reason
    assert invalid_reason is not None
    assert "limit price" in invalid_reason
    assert pending.status == OrderStatus.PENDING
    assert simulation.orders[1].status == OrderStatus.CANCELLED
    cancellation_reason = simulation.orders[1].reason
    assert cancellation_reason is not None
    assert "finished" in cancellation_reason
