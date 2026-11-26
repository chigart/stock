import logging
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime

from alpaca.data.enums import DataFeed
from alpaca.data.live import StockDataStream

from stock_market_platform.providers.alpaca.config import AlpacaFeed, AlpacaSettings
from stock_market_platform.providers.alpaca.exceptions import (
    AlpacaAuthenticationError,
    AlpacaConnectionError,
    AlpacaFeedError,
    AlpacaMessageError,
    AlpacaProviderError,
    AlpacaSubscriptionError,
)
from stock_market_platform.providers.alpaca.handlers import (
    AlpacaMessageHandlers,
    Clock,
    MessageSink,
    utc_now,
)
from stock_market_platform.providers.alpaca.mapper import (
    is_unknown_market_data_message,
)

logger = logging.getLogger(__name__)

_SUBSCRIPTION_CHANNELS = (
    "trades",
    "quotes",
    "bars",
    "updatedBars",
    "corrections",
    "cancelErrors",
)
_TEST_STREAM_URL = "wss://stream.data.alpaca.markets/v2/test"
_DATA_MESSAGE_TYPES = {"t", "q", "b", "u", "c", "x"}
UnknownMarketMessageHandler = Callable[[Mapping[str, object]], Awaitable[None]]
ConnectionHandler = Callable[[datetime], None]
ValidationErrorHandler = Callable[[AlpacaMessageError], None]


class _ManagedStockDataStream(StockDataStream):
    # alpaca-py logs and consumes control frames; inspect them here to fail closed.
    def __init__(
        self,
        settings: AlpacaSettings,
        *,
        clock: Clock = utc_now,
        on_disconnect: ConnectionHandler | None = None,
        on_reconnect_attempt: ConnectionHandler | None = None,
        on_reconnected: ConnectionHandler | None = None,
    ) -> None:
        self._expected_symbols = frozenset(settings.symbols)
        enabled_channels = set(settings.channels)
        include_extended_events = settings.stream_mode == "live"
        self._expected_subscriptions = {
            "trades": self._expected_symbols if "trades" in enabled_channels else set(),
            "quotes": self._expected_symbols if "quotes" in enabled_channels else set(),
            "bars": self._expected_symbols if "bars" in enabled_channels else set(),
            "updatedBars": (
                self._expected_symbols
                if "bars" in enabled_channels and include_extended_events
                else set()
            ),
            "corrections": (
                self._expected_symbols
                if "trades" in enabled_channels and include_extended_events
                else set()
            ),
            "cancelErrors": (
                self._expected_symbols
                if "trades" in enabled_channels and include_extended_events
                else set()
            ),
        }
        self._provider_failure: AlpacaProviderError | None = None
        self._feed: AlpacaFeed = settings.feed
        self._stream_mode = settings.stream_mode
        self._unknown_message_handler: UnknownMarketMessageHandler | None = None
        self._clock = clock
        self._on_disconnect = on_disconnect
        self._on_reconnect_attempt = on_reconnect_attempt
        self._on_reconnected = on_reconnected
        self._connection_attempts = 0
        self._authenticated_once = False
        self._connection_authenticated = False
        try:
            feed = DataFeed(settings.feed)
            super().__init__(
                api_key=settings.api_key,
                secret_key=settings.secret_key,
                raw_data=True,
                feed=feed,
                websocket_params={
                    "open_timeout": settings.connection_timeout_seconds
                },
                url_override=(
                    _TEST_STREAM_URL if settings.stream_mode == "test" else None
                ),
            )
        except ValueError as error:
            raise AlpacaFeedError(
                f"Unsupported Alpaca stock data feed: {settings.feed}"
            ) from error

    @property
    def provider_failure(self) -> AlpacaProviderError | None:
        return self._provider_failure

    def fail(self, error: AlpacaProviderError) -> None:
        self._record_failure(error)

    def set_unknown_message_handler(self, handler: UnknownMarketMessageHandler) -> None:
        self._unknown_message_handler = handler

    def run(self) -> None:
        try:
            super().run()
        except (TimeoutError, OSError) as error:
            self._record_failure(
                AlpacaConnectionError(f"Alpaca stream connection failed: {error}")
            )
        if self._provider_failure is not None:
            raise self._provider_failure

    async def _connect(self) -> None:
        if self._connection_attempts > 0 and self._on_reconnect_attempt is not None:
            self._on_reconnect_attempt(self._clock())
        self._connection_attempts += 1
        try:
            await super()._connect()
        except ValueError as error:
            self._record_failure(
                AlpacaConnectionError(
                    "Alpaca rejected the WebSocket handshake; check the endpoint "
                    "and account connection limit"
                )
            )
            raise error
        logger.info("Alpaca WebSocket connection established")

    async def _auth(self) -> None:
        try:
            await super()._auth()
        except ValueError as error:
            description = str(error)
            if "subscription" in description.lower() or "feed" in description.lower():
                failure: AlpacaProviderError = AlpacaFeedError(
                    f"Alpaca account cannot access feed {self._feed!r}: {description}"
                )
            else:
                failure = AlpacaAuthenticationError(
                    f"Alpaca WebSocket authentication failed: {description}"
                )
            self._record_failure(failure)
            raise error
        if self._authenticated_once and self._on_reconnected is not None:
            self._on_reconnected(self._clock())
        self._authenticated_once = True
        self._connection_authenticated = True
        logger.info("Alpaca WebSocket authentication succeeded")

    async def close(self) -> None:
        run = self._run
        stopping = run is not None and run.stopping
        if (
            self._connection_authenticated
            and not stopping
            and self._on_disconnect is not None
        ):
            self._on_disconnect(self._clock())
        self._connection_authenticated = False
        await super().close()

    async def _dispatch(self, msg: dict[str, object]) -> None:
        message = msg
        message_type = message.get("T")
        if message_type == "error":
            self._record_failure(self._control_error(message))
            return
        if message_type == "subscription":
            failure = self._validate_subscription_acknowledgement(message)
            if failure is not None:
                self._record_failure(failure)
                return
            logger.info(
                "Alpaca subscriptions acknowledged",
                extra={
                    "feed": self._feed,
                    "symbols": sorted(self._expected_symbols),
                    "stream_mode": self._stream_mode,
                    "channels": list(_SUBSCRIPTION_CHANNELS),
                },
            )
        elif message_type not in _DATA_MESSAGE_TYPES:
            if is_unknown_market_data_message(message):
                if self._unknown_message_handler is None:
                    self._record_failure(
                        AlpacaProviderError(
                            "Unknown market-data message received without a handler"
                        )
                    )
                    return
                await self._unknown_message_handler(message)
            else:
                logger.warning(
                    "Ignoring unrecognized Alpaca WebSocket control message",
                    extra={"message_type": message_type},
                )
            return
        await super()._dispatch(message)

    def _record_failure(self, error: AlpacaProviderError) -> None:
        if self._provider_failure is not None:
            return
        self._provider_failure = error
        logger.error(
            "Alpaca stream stopping after provider failure: %s",
            error,
            extra={"error_type": type(error).__name__},
        )
        self.stop()

    def _validate_subscription_acknowledgement(
        self, message: dict[str, object]
    ) -> AlpacaSubscriptionError | None:
        for channel, expected_symbols in self._expected_subscriptions.items():
            if channel not in message and not expected_symbols:
                continue
            acknowledged = message.get(channel)
            if not isinstance(acknowledged, list) or not all(
                isinstance(symbol, str) for symbol in acknowledged
            ):
                return AlpacaSubscriptionError(
                    f"Alpaca acknowledgement omitted subscription channel {channel}"
                )
            acknowledged_symbols = set(acknowledged)
            if acknowledged_symbols != expected_symbols:
                return AlpacaSubscriptionError(
                    f"Alpaca acknowledged {channel} symbols "
                    f"{sorted(acknowledged_symbols)}, expected "
                    f"{sorted(expected_symbols)}"
                )
        return None

    @staticmethod
    def _control_error(message: dict[str, object]) -> AlpacaProviderError:
        code = message.get("code")
        description = message.get("msg", "unspecified provider error")
        if code == 405:
            return AlpacaSubscriptionError(
                f"Alpaca symbol subscription limit exceeded: {description}"
            )
        if code == 406:
            return AlpacaConnectionError(
                f"Alpaca stream connection limit exceeded: {description}"
            )
        if code in (401, 402):
            return AlpacaAuthenticationError(
                f"Alpaca rejected stream authentication: {description}"
            )
        if code == 409:
            return AlpacaFeedError(
                f"Alpaca account does not have access to the configured feed: "
                f"{description}"
            )
        if code == 400:
            return AlpacaSubscriptionError(
                f"Alpaca rejected the subscription request: {description}"
            )
        return AlpacaProviderError(
            f"Alpaca WebSocket error (code {code!r}): {description}"
        )


class AlpacaClient:
    """Configure and run one Alpaca stock-data stream."""

    def __init__(
        self,
        settings: AlpacaSettings,
        sink: MessageSink,
        clock: Clock = utc_now,
        *,
        on_disconnect: ConnectionHandler | None = None,
        on_reconnect_attempt: ConnectionHandler | None = None,
        on_reconnected: ConnectionHandler | None = None,
        on_validation_error: ValidationErrorHandler | None = None,
    ) -> None:
        self._on_validation_error = on_validation_error
        self._stream = _ManagedStockDataStream(
            settings,
            clock=clock,
            on_disconnect=on_disconnect,
            on_reconnect_attempt=on_reconnect_attempt,
            on_reconnected=on_reconnected,
        )
        self._handlers = AlpacaMessageHandlers(
            settings.feed,
            sink,
            self._handle_failure,
            clock=clock,
            stream_mode=settings.stream_mode,
        )
        self._stream.set_unknown_message_handler(
            self._handlers.on_unknown_market_message
        )
        self._subscribe(settings)

    def _handle_failure(self, error: AlpacaProviderError) -> None:
        if (
            isinstance(error, AlpacaMessageError)
            and self._on_validation_error is not None
        ):
            self._on_validation_error(error)
        self._stream.fail(error)

    def _subscribe(self, settings: AlpacaSettings) -> None:
        symbols = settings.symbols
        channels = set(settings.channels)
        if "trades" in channels:
            self._stream.subscribe_trades(self._handlers.on_trade, *symbols)
        if "quotes" in channels:
            self._stream.subscribe_quotes(self._handlers.on_quote, *symbols)
        if "bars" in channels:
            self._stream.subscribe_bars(self._handlers.on_minute_bar, *symbols)
            if settings.stream_mode == "live":
                self._stream.subscribe_updated_bars(
                    self._handlers.on_updated_bar, *symbols
                )
        if settings.stream_mode == "live":
            if "trades" in channels:
                self._stream.register_trade_corrections(
                    self._handlers.on_trade_correction
                )
                self._stream.register_trade_cancels(self._handlers.on_trade_cancel)
        logger.info(
            "Configured Alpaca stream subscriptions",
            extra={
                "feed": settings.feed,
                "stream_mode": settings.stream_mode,
                "symbols": list(symbols),
                "channels": list(settings.channels),
                "updated_bars": (
                    "bars" in channels and settings.stream_mode == "live"
                ),
                "trade_corrections": (
                    "trades" in channels and settings.stream_mode == "live"
                ),
                "trade_cancels": (
                    "trades" in channels and settings.stream_mode == "live"
                ),
            },
        )

    def run(self) -> None:
        self._stream.run()

    def stop(self) -> None:
        self._stream.stop()
