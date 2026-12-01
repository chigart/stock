WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(event_time) AS event_time,
        any(trade_id) AS trade_id,
        any(price) AS price,
        any(quantity) AS quantity,
        any(exchange) AS exchange
    FROM market_trades
    GROUP BY event_id
)
SELECT symbol, event_time, trade_id, price, quantity, exchange
FROM deduplicated
ORDER BY symbol, event_time DESC
LIMIT 1 BY symbol;
