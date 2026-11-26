import pytest
from pydantic import ValidationError

from stock_market_platform.providers.alpaca.config import (
    AlpacaConfigurationError,
    AlpacaSettings,
    load_alpaca_settings,
)


def test_alpaca_settings_defaults_and_normalizes_symbols() -> None:
    settings = AlpacaSettings(
        api_key="key",
        secret_key="secret",
        symbols=(" aapl", " msft", "NVDA "),
    )

    assert settings.feed == "iex"
    assert settings.symbols == ("AAPL", "MSFT", "NVDA")
    assert settings.channels == ("trades", "quotes", "bars")
    assert settings.stream_mode == "live"
    assert settings.max_symbols == 30
    assert settings.connection_timeout_seconds == 10
    assert "key" not in repr(settings)
    assert "secret" not in repr(settings)


@pytest.mark.parametrize(
    ("symbols", "max_symbols"),
    [
        ("AAPL,AAPL", 30),
        ("AAPL,,MSFT", 30),
        ("AAPL,TOO/LONG", 30),
        ("AAPL,MSFT", 1),
    ],
)
def test_alpaca_settings_rejects_invalid_symbol_subscriptions(
    symbols: str, max_symbols: int
) -> None:
    with pytest.raises(ValidationError):
        AlpacaSettings.model_validate(
            {
                "api_key": "key",
                "secret_key": "secret",
                "symbols": symbols,
                "max_symbols": max_symbols,
            }
        )


def test_alpaca_settings_rejects_invalid_feed_and_stream_mode() -> None:
    with pytest.raises(ValidationError):
        AlpacaSettings.model_validate(
            {"api_key": "key", "secret_key": "secret", "feed": "unknown"}
        )
    with pytest.raises(ValidationError):
        AlpacaSettings.model_validate(
            {"api_key": "key", "secret_key": "secret", "feed": "otc"}
        )
    with pytest.raises(ValidationError):
        AlpacaSettings.model_validate(
            {
                "api_key": "key",
                "secret_key": "secret",
                "stream_mode": "historical",
            }
        )
    with pytest.raises(ValidationError, match="requires only FAKEPACA"):
        AlpacaSettings.model_validate(
            {
                "api_key": "key",
                "secret_key": "secret",
                "stream_mode": "test",
            }
        )


@pytest.mark.parametrize(
    "channels",
    [(), ("trades", "trades"), ("trades", "dailyBars"), ("trades", "")],
)
def test_alpaca_settings_rejects_invalid_channels(channels: tuple[str, ...]) -> None:
    with pytest.raises(ValidationError):
        AlpacaSettings.model_validate(
            {"api_key": "key", "secret_key": "secret", "channels": channels}
        )


def test_load_alpaca_settings_requires_both_credentials(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "stock_market_platform.providers.alpaca.config.PROJECT_ROOT", tmp_path
    )

    with pytest.raises(
        AlpacaConfigurationError,
        match="ALPACA_API_KEY and ALPACA_SECRET_KEY",
    ):
        load_alpaca_settings({})


def test_load_alpaca_settings_reads_config_from_environment(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "stock_market_platform.providers.alpaca.config.PROJECT_ROOT", tmp_path
    )

    settings = load_alpaca_settings(
        {
            "ALPACA_API_KEY": "key",
            "ALPACA_SECRET_KEY": "secret",
            "ALPACA_FEED": "sip",
            "ALPACA_SYMBOLS": "aapl,msft",
            "ALPACA_CHANNELS": "quotes,bars",
            "ALPACA_MAX_SYMBOLS": "2",
            "ALPACA_CONNECTION_TIMEOUT_SECONDS": "15",
        }
    )

    assert settings.feed == "sip"
    assert settings.symbols == ("AAPL", "MSFT")
    assert settings.channels == ("quotes", "bars")
    assert settings.max_symbols == 2
    assert settings.connection_timeout_seconds == 15


def test_load_alpaca_test_mode_defaults_to_fakepaca(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "stock_market_platform.providers.alpaca.config.PROJECT_ROOT", tmp_path
    )

    settings = load_alpaca_settings(
        {
            "ALPACA_API_KEY": "key",
            "ALPACA_SECRET_KEY": "secret",
            "ALPACA_STREAM_MODE": "test",
        }
    )

    assert settings.stream_mode == "test"
    assert settings.symbols == ("FAKEPACA",)
