# Alpaca event mapping

The adapter consumes Alpaca's stock market data v2 stream. The complete
provider message is retained in `RawProviderMessage.payload`; canonical events
contain only the fields listed below. Keep the provider payload unchanged so
that new or currently unsupported fields remain available for replay.

## Trade to canonical trade

| Alpaca field | Canonical field | Conversion |
|---|---|---|
| `S` | `symbol` | Trim and uppercase for the canonical symbol; retain original value in raw payload |
| `i` | `trade_id` | Convert provider integer ID to a decimal string |
| `p` | `price` | Convert using `Decimal(str(value))` |
| `s` | `quantity` | Convert using `Decimal(str(value))` |
| `x` | `exchange` | Preserve exchange code |
| `c` | `conditions` | Preserve string array when present |
| `z` | `tape` | Preserve when present |
| `t` | `event_time` | Parse RFC-3339 timestamp and normalize to UTC |
| Envelope `feed` | `provider_feed` | Preserve configured feed |
| Envelope `received_at` | `received_at` | Use application receipt time, not `t` |
| Constant | `source` | Set to `alpaca` |

Alpaca does not provide currency in the stock trade message. Do not infer it
from the symbol; leave canonical `currency` absent.

## Quote to canonical quote

| Alpaca field | Canonical field | Conversion |
|---|---|---|
| `S` | `symbol` | Trim and uppercase for the canonical symbol; retain original value in raw payload |
| `bp`, `ap` | `bid_price`, `ask_price` | Convert using `Decimal(str(value))` |
| `bs`, `as` | `bid_size`, `ask_size` | Convert using `Decimal(str(value))`; sizes are in round lots |
| `bx`, `ax` | `bid_exchange`, `ask_exchange` | Preserve separately; do not merge into one exchange field |
| `c` | `conditions` | Preserve string array when present |
| `z` | `tape` | Preserve when present |
| `t` | `event_time` | Parse RFC-3339 timestamp and normalize to UTC |
| Envelope `feed` | `provider_feed` | Preserve configured feed |
| Envelope `received_at` | `received_at` | Use application receipt time, not `t` |
| Constant | `source` | Set to `alpaca` |

Quote currency is not included in the provider message and is left absent.

## Minute bar to canonical bar

| Alpaca field | Canonical field | Conversion |
|---|---|---|
| `S` | `symbol` | Trim and uppercase for the canonical symbol; retain original value in raw payload |
| `o`, `h`, `l`, `c` | `open`, `high`, `low`, `close` | Convert using `Decimal(str(value))` |
| `v` | `volume` | Convert using `Decimal(str(value))` |
| `vw` | `vwap` | Convert using `Decimal(str(value))` when present |
| `n` | `trade_count` | Preserve as integer when present |
| `t` | `window_start` | Parse RFC-3339 timestamp and normalize to UTC |
| `t` plus one minute | `window_end`, `event_time` | Set end and event time to the minute boundary after the start |
| Envelope `feed` | `provider_feed` | Preserve configured feed |
| Envelope `received_at` | `received_at` | Use application receipt time, not `t` |
| Constant | `source` | Set to `alpaca` |

Alpaca emits a minute bar after the minute boundary; its `t` identifies the
start of the minute whose trades it aggregates. Canonical `event_time` is the
window end, not the provider's start timestamp. Bar price, volume, and VWAP
conversions use decimal strings to avoid binary floating-point conversion
artifacts.

## Raw-only events and unsupported types

| Provider event | Handling |
|---|---|
| Updated bar (`T: "u"`) | Keep as raw event. It can revise a previously emitted bar after a late trade; do not publish it as a new canonical bar without a revision policy. |
| Trade correction (`T: "c"`) | Keep as raw event, including original and corrected trade fields. No canonical correction model exists. |
| Trade cancellation/error (`T: "x"`) | Keep as raw event, including the action and trade fields. No canonical cancellation model exists. |
| Other provider message types | Do not coerce to trade, quote, or bar. Handle control messages separately; preserve supported raw market messages or report unsupported types. |

The raw envelope keeps provider field names and JSON values unchanged,
including fields not listed here. Raw serialization does not use the canonical
event codec. Timestamps in envelope metadata are timezone-aware UTC values;
`provider_event_time` comes from provider field `t` and `received_at` is
captured by the application.

This mapping follows Alpaca's [real-time stock data v2 message
schemas](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data).
