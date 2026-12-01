WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(event_time) AS event_time,
        any(trade_id) AS trade_id,
        any(price) AS price,
        any(quantity) AS quantity
    FROM market_trades
    GROUP BY event_id
)
SELECT symbol, event_time, trade_id, price, quantity
FROM deduplicated
WHERE event_time >= {start_time:DateTime64(6, 'UTC')}
  AND event_time < {end_time:DateTime64(6, 'UTC')}
ORDER BY symbol, event_time;
