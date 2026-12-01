WITH deduplicated AS
(
    SELECT
        aggregation_id,
        any(symbol) AS symbol,
        any(window_start) AS window_start,
        any(window_end) AS window_end,
        any(trade_count) AS trade_count,
        any(total_volume) AS total_volume,
        any(vwap) AS vwap
    FROM trade_aggregates_1m
    GROUP BY aggregation_id
)
SELECT symbol, window_start, window_end, trade_count, total_volume, vwap
FROM deduplicated
ORDER BY symbol, window_start;
