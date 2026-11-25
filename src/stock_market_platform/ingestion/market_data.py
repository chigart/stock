from stock_market_platform.providers.alpaca.client import AlpacaClient
from stock_market_platform.providers.alpaca.config import AlpacaSettings
from stock_market_platform.providers.alpaca.handlers import Clock, MessageSink, utc_now


class MarketDataIngestion:
    """Run an Alpaca stream and deliver provider messages to an async sink."""

    def __init__(
        self,
        settings: AlpacaSettings,
        sink: MessageSink,
        *,
        clock: Clock = utc_now,
    ) -> None:
        self._client = AlpacaClient(settings, sink, clock=clock)

    def run(self) -> None:
        self._client.run()

    def stop(self) -> None:
        self._client.stop()
