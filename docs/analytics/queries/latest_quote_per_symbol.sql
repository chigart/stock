WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(event_time) AS event_time,
        any(bid_price) AS bid_price,
        any(ask_price) AS ask_price,
        any(bid_size) AS bid_size,
        any(ask_size) AS ask_size
    FROM market_quotes
    GROUP BY event_id
)
SELECT symbol, event_time, bid_price, ask_price, bid_size, ask_size
FROM deduplicated
ORDER BY symbol, event_time DESC
LIMIT 1 BY symbol;
