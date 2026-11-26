# Market-data limitations

## Feed coverage and account entitlements

The application defaults to Alpaca's IEX stock feed. IEX is exchange-specific
data, not a consolidated view of activity across all U.S. exchanges. Prices,
quotes, and volume observed on IEX can differ from consolidated SIP data;
this project must not describe IEX data as complete U.S. market coverage or
as the National Best Bid and Offer.

Alpaca's published plan table currently lists Basic real-time equities as
IEX-only, with a 30-symbol WebSocket subscription limit and historical data
limited to the latest 15 minutes. SIP and other feed access, symbol limits,
and concurrent connection entitlements depend on the account's plan and may
change. Verify the account's current entitlements before configuring this
application. The application uses the requested feed and reports access
failures; it does not silently substitute another feed.

Sources: [Alpaca market-data plans](https://docs.alpaca.markets/us/docs/about-market-data-api),
[market-data FAQ](https://docs.alpaca.markets/us/docs/market-data-faq).

## WebSocket delivery and gaps

Alpaca limits the number of connections to a stream endpoint according to the
subscription; many subscriptions allow only one active connection. A second
application or another local process using that connection can be rejected.
The project uses one stream for its configured symbols and channels.

The SDK reconnects after transient connection failures and re-authenticates
and re-subscribes. Reconnection does not backfill messages missed while
disconnected. The application reports disconnects and estimated gap duration,
but historical reconciliation and replay are not implemented. A successful
WebSocket connection is not a guarantee of complete, timely, correctly
sequenced, or error-free market data.

See Alpaca's [WebSocket documentation](https://docs.alpaca.markets/us/docs/streaming-market-data)
for current connection and protocol behavior.

## Revisions and adjustments

Alpaca can send an updated minute bar after late trades revise a previously
emitted bar. Trade corrections and trade cancellation/error messages can also
arrive after the original trade. The current pipeline preserves these
messages in `market.raw.alpaca` but does not apply them to canonical events or
maintain a corrected market-data view. Consumers must not interpret raw-only
messages as ordinary new trades or bars.

## Local retention and data-use restrictions

Market data is retained locally in Kafka's persistent volume. The current
topics use seven-day retention, but retention is not a substitute for an
authorized archive or a completeness guarantee. This repository does not
include a hosted service, an API for external users, or a mechanism for
redistributing provider data.

Use the data only as permitted by the account's applicable Alpaca and market
data agreements. Do not publish, expose, commit, or redistribute raw or
derived market data through this repository, screenshots, logs, or external
services. Keep credentials and `.env` files private. Review the current
[Alpaca disclosures and agreements](https://alpaca.markets/disclosures) and
any applicable exchange/data-provider terms before using or sharing data.
