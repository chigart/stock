WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(interval) AS interval,
        any(window_start) AS window_start,
        any(window_end) AS window_end,
        any(open) AS open,
        any(high) AS high,
        any(low) AS low,
        any(close) AS close,
        any(volume) AS volume
    FROM market_bars
    GROUP BY event_id
)
SELECT
    symbol, interval, window_start, window_end, open, high, low, close, volume
FROM deduplicated
ORDER BY symbol, interval, window_end DESC
LIMIT 1 BY symbol, interval;
