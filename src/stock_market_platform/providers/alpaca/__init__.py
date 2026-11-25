"""Alpaca stock market-data provider."""

from stock_market_platform.providers.alpaca.client import AlpacaClient
from stock_market_platform.providers.alpaca.config import (
    AlpacaConfigurationError,
    AlpacaSettings,
    load_alpaca_settings,
)
from stock_market_platform.providers.alpaca.exceptions import (
    AlpacaAuthenticationError,
    AlpacaConnectionError,
    AlpacaFeedError,
    AlpacaIngestionError,
    AlpacaMessageError,
    AlpacaProviderError,
    AlpacaSubscriptionError,
)
from stock_market_platform.providers.alpaca.mapper import AlpacaProviderMessage

__all__ = [
    "AlpacaClient",
    "AlpacaAuthenticationError",
    "AlpacaConfigurationError",
    "AlpacaConnectionError",
    "AlpacaFeedError",
    "AlpacaIngestionError",
    "AlpacaMessageError",
    "AlpacaProviderError",
    "AlpacaProviderMessage",
    "AlpacaSettings",
    "AlpacaSubscriptionError",
    "load_alpaca_settings",
]
