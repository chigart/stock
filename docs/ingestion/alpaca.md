# Alpaca market-data setup

The project uses the official [`alpaca-py`](https://github.com/alpacahq/alpaca-py)
SDK (`0.45.0`), whose supported Python range includes this project's Python
3.11 minimum. The real-time stock client is `StockDataStream` from
`alpaca.data.live`. The adapter uses one configured stream for all symbols and
hands validated provider messages to an asynchronous ingestion callback. The
callback can use the provider-agnostic raw-first Kafka pipeline; supported
trades, quotes, and minute bars are normalized only after their raw records are
confirmed. Updated bars, corrections, cancellations, and unknown market
messages are retained raw-only. The ingestion CLI configures symbols and
channels and supports Kafka publishing, provider-only dry runs, and Alpaca's
documented test stream.

## Credentials and environment

Copy `.env.example` to `.env` and set `ALPACA_API_KEY` and
`ALPACA_SECRET_KEY` using the key pair from the Alpaca account. Stock market
data requires authentication. The Trading API key/secret pair is used for
stream authentication; do not put credentials in source code or commit `.env`.
The configuration loader raises a clear error if either credential is absent.
It is only called when Alpaca settings are explicitly loaded, so unrelated
commands do not require Alpaca credentials.

The configurable settings are:

| Variable | Default | Purpose |
|---|---|---|
| `ALPACA_API_KEY` | (required) | Alpaca API key |
| `ALPACA_SECRET_KEY` | (required) | Alpaca API secret |
| `ALPACA_FEED` | `iex` | Requested stock data feed; access errors are not replaced with another feed |
| `ALPACA_SYMBOLS` | `AAPL,MSFT,NVDA` | Comma-separated stock symbols |
| `ALPACA_CHANNELS` | `trades,quotes,bars` | Comma-separated stream channels |
| `ALPACA_STREAM_MODE` | `live` | `live` market data or `test` FAKEPACA stream |
| `ALPACA_MAX_SYMBOLS` | `30` | Local maximum configured symbols; must fit the account's subscription |
| `ALPACA_CONNECTION_TIMEOUT_SECONDS` | `10` | WebSocket connection-open timeout |

Symbols are normalized to uppercase. Empty, duplicate, malformed, and
over-limit symbol lists are rejected before a stream is started.
Channels can be selected with `--channels trades quotes bars`; trade
corrections/cancellations follow `trades`, and updated minute bars follow
`bars`. Empty, duplicate, and unsupported channels are rejected.
Supported stock-stream feeds are `iex`, `sip`, `delayed_sip`, `boats`, and
`overnight`; the SDK rejects other feeds for `StockDataStream`.

## CLI and test stream

After starting Kafka and initializing topics, run:

```bash
python -m stock_market_platform ingest alpaca \
  --symbols AAPL MSFT NVDA \
  --channels trades quotes bars
```

Command-line symbols and channels override their environment settings.
`--dry-run` connects to Alpaca, validates and normalizes incoming messages,
prints a message-count summary on shutdown, and never initializes or publishes
to Kafka:

```bash
python -m stock_market_platform ingest alpaca \
  --symbols AAPL --channels trades quotes bars --dry-run
```

Use `--test-stream` to connect to Alpaca's documented `/v2/test` endpoint with
the `FAKEPACA` symbol, including outside market hours. Omit live `--symbols`
or pass `--symbols FAKEPACA`; test mode rejects real symbols.
Test-stream messages carry `stream_mode=test` in the raw envelope and are
deliberately never published to canonical market topics, even when Kafka
publishing is enabled. For a provider connectivity check with no Kafka
connection, run:

```bash
python -m stock_market_platform ingest alpaca \
  --channels trades quotes bars --test-stream --dry-run
```

### Optional external smoke tests

Normal pytest runs exclude external checks and do not require Alpaca
credentials. To verify the test stream manually, set the API credentials in
`.env` or the environment and run:

```bash
python -m pytest -o addopts= -m external \
  tests/external/test_alpaca_smoke.py -k test_stream -v
```

After the test-stream check passes, the configured IEX feed can be checked
while the stock market is open:

```bash
RUN_ALPACA_LIVE_SMOKE=1 python -m pytest -o addopts= -m external \
  tests/external/test_alpaca_smoke.py -k configured_iex -v
```

The test-stream smoke test asserts that received messages are marked
`stream_mode=test` and use `FAKEPACA`. The live check requires
`ALPACA_FEED=iex`; do not run it outside market hours expecting a message.

## Feed and subscription constraints

The current Trading API Basic subscription provides real-time IEX stock data,
up to 30 WebSocket stock symbols, and historical data limited to the latest
15 minutes. Most subscriptions permit one active stream connection per
endpoint. These are account plan limits, not guarantees: confirm the current
entitlements for the configured Alpaca account. The application defaults its
local symbol limit to 30 but allows it to be configured; increasing that
setting does not expand account access. No paid plan is required for the
initial IEX setup.

The selected feed is passed through as configured. Authentication or
subscription failures must be surfaced rather than silently switching feeds.
The SDK's built-in reconnect loop handles transient network interruptions with
backoff. Its data-staleness timeout remains disabled because a valid symbol can
be quiet, especially outside regular trading hours.

The adapter checks Alpaca authentication and subscription responses before
letting the SDK's dispatcher consume them. This is necessary because the pinned
SDK otherwise logs provider errors without exposing them to the caller. The
adapter still relies on the SDK for transient reconnects; it does not start a
second reconnect loop.

`MarketDataIngestion(settings, async_sink).run()` starts the blocking stream;
`stop()` requests a graceful stop and may be called from another thread. The
async sink receives an `AlpacaProviderMessage` with the original provider
payload, feed, event timestamp, and local receipt timestamp. A sink is required
so messages are never silently discarded. `AlpacaIngestionApplication` in
`stock_market_platform.ingestion.application` coordinates the stream with the
raw-first Kafka pipeline and producer, handles SIGINT/SIGTERM shutdown, waits
for stream callbacks to finish, and flushes Kafka before returning. It logs
periodic ingestion metrics and reports pending or failed deliveries.

The pinned SDK handles transient reconnections with bounded backoff,
re-authenticates, and resends registered subscriptions; the application does
not start a second reconnect loop or switch feeds. Connection gaps and their
estimated duration are logged, but a WebSocket reconnect does not recover
missed events. Historical reconciliation is not implemented. The producer uses
a bounded local queue and stops ingestion after its bounded queue-capacity wait
is exhausted rather than silently dropping a provider message. Raw and
canonical Kafka writes are not atomic; canonical publishing is skipped if raw
delivery is not confirmed, while a later canonical failure may leave a
raw-only record. The raw envelope has a dedicated JSON codec, and the canonical
field mappings and conversion rules are documented in the
[Alpaca event mapping](alpaca-event-mapping.md).

## Stream data and API behavior

`StockDataStream` provides asynchronous callback subscriptions for stock
trades, quotes, minute bars, and updated bars. Minute bars aggregate trades
from the previous minute; updated bars can revise a prior minute when late
trades arrive. Alpaca's stock stream reports trade corrections and cancel/error
messages with trade subscriptions, so those event types must be preserved by
ingestion rather than treated as ordinary new trades or discarded. The pinned
SDK's MessagePack decoder can provide the event timestamp as a MessagePack
`Timestamp` even in raw-data mode. Ingestion converts it to a timezone-aware
timestamp and preserves its nanosecond precision as an ISO string in the JSON
raw envelope. It also accepts timezone-aware datetimes or RFC-3339 strings and
rejects naive timestamps.

Official references:

- [Alpaca Market Data API and subscription plans](https://docs.alpaca.markets/us/docs/about-market-data-api)
- [Alpaca stock WebSocket data](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data)
- [Alpaca WebSocket authentication and protocol](https://docs.alpaca.markets/us/docs/streaming-market-data)
- [alpaca-py real-time data API](https://alpaca.markets/sdks/python/api_reference/data/stock/live.html)
- [alpaca-py market-data guide](https://alpaca.markets/sdks/python/market_data.html)
