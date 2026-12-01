WITH deduplicated AS
(
    SELECT
        event_id,
        any(symbol) AS symbol,
        any(quantity) AS quantity
    FROM market_trades
    GROUP BY event_id
)
SELECT symbol, sum(quantity) AS total_volume
FROM deduplicated
GROUP BY symbol
ORDER BY total_volume DESC
LIMIT 10;
