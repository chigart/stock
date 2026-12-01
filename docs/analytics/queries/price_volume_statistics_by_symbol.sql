WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(price) AS price,
        any(quantity) AS quantity
    FROM market_trades
    GROUP BY event_id
)
SELECT
    symbol,
    count() AS trade_count,
    min(price) AS minimum_price,
    max(price) AS maximum_price,
    avg(price) AS average_price,
    sum(quantity) AS total_volume
FROM deduplicated
GROUP BY symbol
ORDER BY symbol;
