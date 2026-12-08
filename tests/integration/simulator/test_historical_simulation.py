import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from stock_market_platform.cli import main
from tests.unit.simulator.conftest import make_bar, write_gold


def test_local_cli_runs_a_complete_gold_to_portfolio_scenario(
    tmp_path: Path,
    capsys,
) -> None:
    write_gold(
        tmp_path,
        [
            make_bar(
                "key-a",
                date(2020, 1, 2),
                open_price="10",
                high="11",
                low="9",
                close="10",
            ),
            make_bar(
                "key-a",
                date(2020, 1, 3),
                open_price="11",
                high="13",
                low="10",
                close="12",
            ),
        ],
    )

    result = main(
        [
            "simulator",
            "run",
            "--gold-dir",
            str(tmp_path),
            "--instrument-keys",
            "key-a",
            "--start-date",
            "2020-01-02",
            "--end-date",
            "2020-01-03",
            "--starting-cash",
            "1000",
            "--order",
            "key-a,buy,market,10",
        ]
    )

    report = json.loads(capsys.readouterr().out)
    assert result == 0
    assert report["status"] == "finished"
    assert report["orders"][0]["status"] == "filled"
    assert report["executions"][0]["price"] == str(Decimal("10.00000000000000000000000000000000000000"))
    assert report["metrics"]["ending_equity"] == str(
        Decimal("1020.00000000000000000000000000000000000000")
    )

    inspected = main(
        [
            "simulator",
            "inspect",
            "--gold-dir",
            str(tmp_path),
        ]
    )
    inspection = json.loads(capsys.readouterr().out)

    assert inspected == 0
    assert inspection["instruments"][0]["instrument"]["instrument_key"] == "key-a"
    assert inspection["session_count"] == 2
