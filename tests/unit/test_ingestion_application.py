import signal
from collections.abc import Callable

import pytest

from stock_market_platform.config import KafkaSettings
from stock_market_platform.ingestion.application import AlpacaIngestionApplication
from stock_market_platform.kafka.producer import DeliverySummary, KafkaDeliveryError
from stock_market_platform.providers.alpaca.config import AlpacaSettings


class FakeProducer:
    def __init__(self, pending: int = 0) -> None:
        self.pending = pending
        self.flush_timeouts: list[float] = []

    @property
    def delivery_summary(self) -> DeliverySummary:
        return DeliverySummary(submitted=0, delivered=0, failed=0)

    def publish_bytes_and_wait(
        self, topic: str, key: bytes, value: bytes, timeout: float = 10
    ) -> None:
        raise AssertionError("No market data is expected in this test")

    def publish_and_wait(self, event: object, timeout: float = 10) -> None:
        raise AssertionError("No market data is expected in this test")

    def flush(self, timeout: float = 10) -> int:
        self.flush_timeouts.append(timeout)
        return self.pending


class FakeClient:
    def __init__(self) -> None:
        self.terminate: Callable[[], None] = lambda: None
        self.stop_calls = 0

    def run(self) -> None:
        self.terminate()

    def stop(self) -> None:
        self.stop_calls += 1


def _application(
    producer: FakeProducer,
    client_holder: list[FakeClient],
) -> AlpacaIngestionApplication:
    def client_factory(*_args: object, **_kwargs: object) -> FakeClient:
        client = FakeClient()
        client_holder.append(client)
        return client

    return AlpacaIngestionApplication(
        AlpacaSettings(api_key="test-key", secret_key="test-secret"),
        KafkaSettings(),
        producer_factory=lambda _settings: producer,
        client_factory=client_factory,
        summary_interval_seconds=3600,
    )


def test_application_stops_on_signal_and_flushes_producer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = FakeProducer()
    clients: list[FakeClient] = []
    registered: dict[signal.Signals, object] = {}
    previous_handler = signal.SIG_DFL

    monkeypatch.setattr(signal, "getsignal", lambda _signum: previous_handler)

    def set_handler(signum: signal.Signals, handler: object) -> object:
        registered[signum] = handler
        return previous_handler

    monkeypatch.setattr(signal, "signal", set_handler)
    application = _application(producer, clients)

    def terminate() -> None:
        handler = registered[signal.SIGTERM]
        if not callable(handler):
            raise AssertionError("SIGTERM handler was not installed")
        handler(signal.SIGTERM, None)

    clients[0].terminate = terminate

    application.run()

    assert clients[0].stop_calls == 2
    assert producer.flush_timeouts == [10]
    assert registered[signal.SIGINT] is previous_handler
    assert registered[signal.SIGTERM] is previous_handler


def test_application_reports_pending_delivery_after_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = FakeProducer(pending=2)
    clients: list[FakeClient] = []
    registered: dict[signal.Signals, object] = {}

    monkeypatch.setattr(signal, "getsignal", lambda _signum: signal.SIG_DFL)
    monkeypatch.setattr(
        signal,
        "signal",
        lambda signum, handler: (
            registered.__setitem__(signum, handler) or signal.SIG_DFL
        ),
    )
    application = _application(producer, clients)

    def terminate() -> None:
        handler = registered[signal.SIGTERM]
        if not callable(handler):
            raise AssertionError("SIGTERM handler was not installed")
        handler(signal.SIGTERM, None)

    clients[0].terminate = terminate

    with pytest.raises(KafkaDeliveryError, match="pending=2"):
        application.run()

    assert producer.flush_timeouts == [10]
    assert clients[0].stop_calls == 2
