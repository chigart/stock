"""Independent command-line interface for historical trading simulations."""

import argparse
import json
import sys
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

from pydantic import ValidationError

from stock_market_platform.simulator.dataset import (
    inspect_gold_dataset,
    load_gold_market_data,
)
from stock_market_platform.simulator.engine import HistoricalSimulation
from stock_market_platform.simulator.models import (
    OrderSide,
    OrderType,
    SimulationConfig,
    SimulationStatus,
)


def _iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must use YYYY-MM-DD format") from error


def _decimal(value: str) -> Decimal:
    try:
        return Decimal(value)
    except InvalidOperation as error:
        raise argparse.ArgumentTypeError("must be a decimal number") from error


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def add_simulator_commands(parser: argparse.ArgumentParser) -> None:
    """Add simulator commands to an existing simulator command parser."""
    commands = parser.add_subparsers(dest="simulator_command", required=True)
    inspect = commands.add_parser(
        "inspect",
        help="validate and list instruments in a Gold game_daily_bars export",
    )
    inspect.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    inspect.add_argument(
        "--dataset-path",
        help="Gold-relative game_daily_bars Parquet path when the manifest has several",
    )
    run = commands.add_parser("run", help="run and report a historical simulation")
    run.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    run.add_argument(
        "--dataset-path",
        help="Gold-relative game_daily_bars Parquet path when the manifest has several",
    )
    run.add_argument("--instrument-keys", nargs="+", required=True)
    run.add_argument("--benchmark-key")
    run.add_argument("--start-date", type=_iso_date, required=True)
    run.add_argument("--end-date", type=_iso_date, required=True)
    run.add_argument("--starting-cash", type=_decimal, default=Decimal("100000"))
    run.add_argument("--transaction-fee", type=_decimal, default=Decimal("0"))
    run.add_argument("--slippage-bps", type=_decimal, default=Decimal("0"))
    run.add_argument("--maximum-order-quantity", type=_positive_int)
    run.add_argument(
        "--order",
        action="append",
        default=[],
        metavar="KEY,SIDE,TYPE,QUANTITY[,LIMIT_PRICE]",
        help="submit a pre-simulation order; repeat for additional orders",
    )


def _parse_order(value: str) -> tuple[str, OrderSide, OrderType, int, Decimal | None]:
    fields = [field.strip() for field in value.split(",")]
    if len(fields) not in (4, 5):
        raise ValueError(
            "orders use KEY,SIDE,TYPE,QUANTITY[,LIMIT_PRICE]"
        )
    try:
        instrument_key = fields[0]
        side = OrderSide(fields[1].lower())
        order_type = OrderType(fields[2].lower())
        quantity = int(fields[3])
        limit_price = Decimal(fields[4]) if len(fields) == 5 else None
    except (ValueError, InvalidOperation) as error:
        raise ValueError(f"invalid order {value!r}: {error}") from error
    if not instrument_key:
        raise ValueError("order instrument key must not be empty")
    if limit_price is not None and not limit_price.is_finite():
        raise ValueError("limit price must be finite")
    if order_type == OrderType.LIMIT and limit_price is None:
        raise ValueError("limit orders require LIMIT_PRICE")
    if order_type == OrderType.MARKET and limit_price is not None:
        raise ValueError("market orders must not specify LIMIT_PRICE")
    return instrument_key, side, order_type, quantity, limit_price


def run_simulator_command(args: argparse.Namespace) -> int:
    try:
        if args.simulator_command == "inspect":
            inspection = inspect_gold_dataset(
                args.gold_dir,
                dataset_path=args.dataset_path,
            )
            print(json.dumps(inspection.model_dump(mode="json"), indent=2))
            return 0
        config = SimulationConfig(
            start_date=args.start_date,
            end_date=args.end_date,
            instrument_keys=tuple(args.instrument_keys),
            starting_cash=args.starting_cash,
            transaction_fee=args.transaction_fee,
            slippage_bps=args.slippage_bps,
            maximum_order_quantity=args.maximum_order_quantity,
            benchmark_instrument_key=args.benchmark_key,
        )
        data_keys = list(config.instrument_keys)
        if config.benchmark_instrument_key is not None:
            data_keys.append(config.benchmark_instrument_key)
        market_data = load_gold_market_data(
            args.gold_dir,
            instrument_keys=tuple(dict.fromkeys(data_keys)),
            start_date=config.start_date,
            end_date=config.end_date,
            dataset_path=args.dataset_path,
        )
        simulation = HistoricalSimulation(config, market_data)
        simulation.start()
        for value in args.order:
            instrument_key, side, order_type, quantity, limit_price = _parse_order(value)
            simulation.submit_order(
                instrument_key=instrument_key,
                side=side,
                order_type=order_type,
                quantity=quantity,
                limit_price=limit_price,
            )
        while simulation.status == SimulationStatus.RUNNING:
            simulation.advance()
        report = {
            "status": simulation.status.value,
            "metrics": simulation.metrics.model_dump(mode="json"),
            "orders": [order.model_dump(mode="json") for order in simulation.orders],
            "executions": [
                execution.model_dump(mode="json")
                for execution in simulation.executions
            ],
            "sessions": [
                snapshot.model_dump(mode="json")
                for snapshot in simulation.snapshots
            ],
        }
        print(json.dumps(report, indent=2))
        return 0
    except (OSError, ValueError, ValidationError) as error:
        print(f"Historical simulation failed: {error}", file=sys.stderr)
        return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    add_simulator_commands(parser)
    return run_simulator_command(parser.parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
