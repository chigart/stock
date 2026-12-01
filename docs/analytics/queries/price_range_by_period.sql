WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(event_time) AS event_time,
        any(price) AS price
    FROM market_trades
    GROUP BY event_id
)
SELECT
    symbol,
    min(price) AS minimum_price,
    max(price) AS maximum_price,
    max(price) - min(price) AS price_range
FROM deduplicated
WHERE event_time >= {start_time:DateTime64(6, 'UTC')}
  AND event_time < {end_time:DateTime64(6, 'UTC')}
GROUP BY symbol
ORDER BY symbol;
