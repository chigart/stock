class AlpacaProviderError(RuntimeError):
    """Base error for Alpaca stream and message failures."""


class AlpacaAuthenticationError(AlpacaProviderError):
    """Raised when Alpaca rejects stream authentication."""


class AlpacaConnectionError(AlpacaProviderError):
    """Raised when Alpaca rejects or cannot establish a stream connection."""


class AlpacaFeedError(AlpacaProviderError):
    """Raised when the account cannot access the configured market-data feed."""


class AlpacaSubscriptionError(AlpacaProviderError):
    """Raised when the provider rejects or changes requested subscriptions."""


class AlpacaMessageError(AlpacaProviderError):
    """Raised when an Alpaca market-data message is malformed or unsupported."""


class AlpacaIngestionError(AlpacaProviderError):
    """Raised when the downstream ingestion callback fails."""
