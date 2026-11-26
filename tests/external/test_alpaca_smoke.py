"""Opt-in Alpaca connectivity checks; excluded from normal pytest runs."""

import os
import threading
import time

import pytest

from stock_market_platform.providers.alpaca.client import AlpacaClient
from stock_market_platform.providers.alpaca.config import (
    AlpacaSettings,
    load_alpaca_settings,
)
from stock_market_platform.providers.alpaca.mapper import AlpacaProviderMessage

pytestmark = pytest.mark.external
_MESSAGE_TIMEOUT_SECONDS = 60
_STOP_TIMEOUT_SECONDS = 10


def test_alpaca_test_stream_receives_marked_message() -> None:
    configured = load_alpaca_settings()
    settings = AlpacaSettings(
        api_key=configured.api_key,
        secret_key=configured.secret_key,
        feed="iex",
        symbols=("FAKEPACA",),
        channels=("trades", "quotes", "bars"),
        stream_mode="test",
    )

    messages = _receive_one_message(settings)

    assert messages
    assert all(message.stream_mode == "test" for message in messages)
    assert all(message.symbol == "FAKEPACA" for message in messages)


@pytest.mark.skipif(
    os.environ.get("RUN_ALPACA_LIVE_SMOKE") != "1",
    reason="set RUN_ALPACA_LIVE_SMOKE=1 to opt into the live IEX check",
)
def test_alpaca_configured_iex_feed_receives_live_message() -> None:
    configured = load_alpaca_settings()
    if configured.feed != "iex":
        pytest.skip("set ALPACA_FEED=iex before running the live smoke test")
    settings = AlpacaSettings(
        api_key=configured.api_key,
        secret_key=configured.secret_key,
        feed="iex",
        symbols=configured.symbols,
        channels=configured.channels,
        stream_mode="live",
        max_symbols=configured.max_symbols,
        connection_timeout_seconds=configured.connection_timeout_seconds,
    )

    messages = _receive_one_message(settings)

    assert messages
    assert all(message.stream_mode == "live" for message in messages)
    assert all(message.feed == "iex" for message in messages)


def _receive_one_message(settings: AlpacaSettings) -> list[AlpacaProviderMessage]:
    messages: list[AlpacaProviderMessage] = []
    message_received = threading.Event()
    failures: list[BaseException] = []

    async def sink(message: AlpacaProviderMessage) -> None:
        messages.append(message)
        message_received.set()

    client = AlpacaClient(settings, sink)

    def run_client() -> None:
        try:
            client.run()
        except BaseException as error:
            failures.append(error)

    thread = threading.Thread(target=run_client, name="alpaca-smoke-test")
    thread.start()
    deadline = time.monotonic() + _MESSAGE_TIMEOUT_SECONDS
    try:
        while (
            thread.is_alive()
            and not message_received.wait(0.1)
            and time.monotonic() < deadline
        ):
            continue
    finally:
        client.stop()
        thread.join(timeout=_STOP_TIMEOUT_SECONDS)

    if thread.is_alive():
        raise AssertionError("Alpaca stream did not stop after the smoke test")
    if failures:
        raise AssertionError(f"Alpaca stream failed: {failures[0]}") from failures[0]
    if not message_received.is_set():
        raise AssertionError(
            f"No Alpaca message arrived within {_MESSAGE_TIMEOUT_SECONDS} seconds"
        )
    return messages
