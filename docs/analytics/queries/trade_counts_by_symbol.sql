WITH deduplicated AS
(
    SELECT
        aggregation_id,
        any(symbol) AS symbol,
        any(trade_count) AS trade_count
    FROM trade_aggregates_1m
    GROUP BY aggregation_id
)
SELECT symbol, sum(trade_count) AS trade_count
FROM deduplicated
GROUP BY symbol
ORDER BY symbol;
