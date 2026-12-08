"""Application lifecycle for Alpaca-to-Kafka ingestion."""

import logging
import signal
import threading
from collections.abc import Callable
from types import FrameType
from typing import Protocol

from stock_market_platform.config import KafkaSettings
from stock_market_platform.ingestion.pipeline import (
    KafkaIngestionPipeline,
    KafkaIngestionPublisher,
)
from stock_market_platform.kafka.producer import (
    DeliverySummary,
    KafkaDeliveryError,
    KafkaEventProducer,
)
from stock_market_platform.observability import start_metrics_server_from_env
from stock_market_platform.providers.alpaca.client import AlpacaClient
from stock_market_platform.providers.alpaca.config import AlpacaSettings
from stock_market_platform.providers.alpaca.handlers import Clock, utc_now
from stock_market_platform.providers.alpaca.mapper import AlpacaProviderMessage
from stock_market_platform.providers.alpaca.normalizer import (
    normalize_alpaca_message,
)
from stock_market_platform.providers.alpaca.raw import serialize_raw_message

logger = logging.getLogger(__name__)

RAW_TOPIC = "market.raw.alpaca"
FLUSH_TIMEOUT_SECONDS = 10


class IngestionClient(Protocol):
    def run(self) -> None: ...

    def stop(self) -> None: ...


class IngestionProducer(KafkaIngestionPublisher, Protocol):
    @property
    def delivery_summary(self) -> DeliverySummary: ...

    def flush(self, timeout: float = 10) -> int: ...


ProducerFactory = Callable[[KafkaSettings], IngestionProducer]
ClientFactory = Callable[..., IngestionClient]
SignalHandler = (
    signal.Handlers | Callable[[int, FrameType | None], object] | int | None
)


class AlpacaIngestionApplication:
    """Coordinate the Alpaca stream, raw-first pipeline, and Kafka producer."""

    def __init__(
        self,
        alpaca_settings: AlpacaSettings,
        kafka_settings: KafkaSettings,
        *,
        producer_factory: ProducerFactory = KafkaEventProducer,
        client_factory: ClientFactory = AlpacaClient,
        clock: Clock = utc_now,
        summary_interval_seconds: float = 60,
    ) -> None:
        self._summary_interval_seconds = summary_interval_seconds
        self._producer = producer_factory(kafka_settings)
        self._pipeline = KafkaIngestionPipeline[AlpacaProviderMessage](
            self._producer,
            raw_topic=RAW_TOPIC,
            serialize_raw=serialize_raw_message,
            normalize=normalize_alpaca_message,
            summary_interval_seconds=summary_interval_seconds,
        )
        self._client = client_factory(
            alpaca_settings,
            self._pipeline.ingest,
            clock=clock,
            on_disconnect=self._pipeline.record_disconnect,
            on_reconnect_attempt=self._pipeline.record_reconnect_attempt,
            on_reconnected=self._pipeline.record_reconnected,
            on_validation_error=self._pipeline.record_validation_error,
        )

    def run(self) -> None:
        """Run until stopped, then drain the stream and flush Kafka delivery."""
        start_metrics_server_from_env("PROMETHEUS_INGESTION_METRICS_PORT")
        failure: BaseException | None = None
        cleanup_errors: list[Exception] = []
        prior_handlers: dict[signal.Signals, SignalHandler] = {}
        summary_stop = threading.Event()
        summary_thread = threading.Thread(
            target=self._summary_loop,
            args=(summary_stop,),
            name="ingestion-statistics",
            daemon=True,
        )

        try:
            for signum in (signal.SIGINT, signal.SIGTERM):
                prior_handlers[signum] = signal.getsignal(signum)
                signal.signal(signum, self._handle_signal)
            summary_thread.start()
            self._client.run()
        except BaseException as error:
            failure = error
        finally:
            summary_stop.set()
            if summary_thread.is_alive():
                summary_thread.join()
            try:
                self._client.stop()
            except Exception as error:
                cleanup_errors.append(error)
                logger.exception("Could not stop Alpaca stream cleanly")
            for signum, handler in prior_handlers.items():
                try:
                    signal.signal(signum, handler)
                except Exception as error:
                    cleanup_errors.append(error)
                    logger.exception(
                        "Could not restore signal handler",
                        extra={"signal": signum.name},
                    )

        pending = 0
        try:
            pending = self._producer.flush(FLUSH_TIMEOUT_SECONDS)
        except Exception as error:
            cleanup_errors.append(error)
            logger.exception("Kafka producer flush failed during shutdown")

        delivery = self._producer.delivery_summary
        self._pipeline.log_summary()
        logger.info(
            "Ingestion shutdown delivery summary: submitted=%s delivered=%s "
            "failed=%s pending=%s",
            delivery.submitted,
            delivery.delivered,
            delivery.failed,
            pending,
        )

        if pending or delivery.failed:
            error = KafkaDeliveryError(
                "Kafka shutdown left messages undelivered: "
                f"pending={pending}, failed={delivery.failed}"
            )
            cleanup_errors.append(error)
            logger.error("%s", error)

        if failure is not None:
            raise failure.with_traceback(failure.__traceback__)
        if cleanup_errors:
            raise cleanup_errors[0]

    def _handle_signal(self, signum: int, _frame: FrameType | None) -> None:
        del _frame
        logger.info(
            "Shutdown signal received; stopping Alpaca stream",
            extra={"signal": signal.Signals(signum).name},
        )
        self._client.stop()

    def _summary_loop(self, stop: threading.Event) -> None:
        while not stop.wait(self._summary_interval_seconds):
            self._pipeline.log_summary()


__all__ = ["AlpacaIngestionApplication"]
