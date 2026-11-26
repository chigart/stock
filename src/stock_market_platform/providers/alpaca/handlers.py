import logging
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone

from stock_market_platform.providers.alpaca.config import (
    AlpacaFeed,
    AlpacaStreamMode,
)
from stock_market_platform.providers.alpaca.exceptions import (
    AlpacaIngestionError,
    AlpacaMessageError,
    AlpacaProviderError,
)
from stock_market_platform.providers.alpaca.mapper import (
    AlpacaHandlerKind,
    AlpacaProviderMessage,
    map_alpaca_message,
    map_unknown_alpaca_message,
)

logger = logging.getLogger(__name__)

MessageSink = Callable[[AlpacaProviderMessage], Awaitable[None]]
FailureHandler = Callable[[AlpacaProviderError], None]
Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class AlpacaMessageHandlers:
    """Validate each stream channel and hand messages to ingestion."""

    def __init__(
        self,
        feed: AlpacaFeed,
        sink: MessageSink,
        on_failure: FailureHandler,
        clock: Clock = utc_now,
        stream_mode: AlpacaStreamMode = "live",
    ) -> None:
        self._feed: AlpacaFeed = feed
        self._stream_mode: AlpacaStreamMode = stream_mode
        self._sink = sink
        self._on_failure = on_failure
        self._clock = clock

    async def on_trade(self, payload: object) -> None:
        await self._handle("trade", payload)

    async def on_quote(self, payload: object) -> None:
        await self._handle("quote", payload)

    async def on_minute_bar(self, payload: object) -> None:
        await self._handle("minute_bar", payload)

    async def on_updated_bar(self, payload: object) -> None:
        await self._handle("updated_bar", payload)

    async def on_trade_correction(self, payload: object) -> None:
        await self._handle("trade_correction", payload)

    async def on_trade_cancel(self, payload: object) -> None:
        await self._handle("trade_cancel", payload)

    async def on_unknown_market_message(self, payload: Mapping[str, object]) -> None:
        try:
            message = map_unknown_alpaca_message(
                payload,
                feed=self._feed,
                received_at=self._clock(),
                stream_mode=self._stream_mode,
            )
            await self._sink(message)
        except AlpacaMessageError as error:
            logger.exception(
                "Invalid unknown Alpaca market-data message",
                extra={"message_type": payload.get("T")},
            )
            self._on_failure(error)
        except Exception as error:
            logger.exception(
                "Unknown Alpaca market-data callback failed",
                extra={"message_type": payload.get("T")},
            )
            self._on_failure(
                AlpacaIngestionError(
                    f"Failed to ingest unknown Alpaca message: {error}"
                )
            )

    async def _handle(
        self, handler_kind: AlpacaHandlerKind, payload: object
    ) -> None:
        try:
            if not isinstance(payload, Mapping):
                raise AlpacaMessageError(
                    "Alpaca stream was not configured to return raw provider fields"
                )
            message = map_alpaca_message(
                payload,
                handler_kind=handler_kind,
                feed=self._feed,
                received_at=self._clock(),
                stream_mode=self._stream_mode,
            )
            await self._sink(message)
        except AlpacaMessageError as error:
            logger.exception(
                "Invalid Alpaca market-data message",
                extra={"message_type": handler_kind},
            )
            self._on_failure(error)
        except Exception as error:
            logger.exception(
                "Alpaca ingestion callback failed",
                extra={"message_type": handler_kind},
            )
            self._on_failure(
                AlpacaIngestionError(
                    f"Failed to ingest Alpaca {handler_kind} message: {error}"
                )
            )
