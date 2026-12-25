SELECT
    symbol,
    date_trunc('hour', timestamp) AS hour,
    AVG(spread) AS avg_spread,
    AVG(mid_price) AS avg_mid_price,
    COUNT(*) AS quote_count
FROM {{ref('quotes_enriched')}}
GROUP BY symbol, date_trunc('hour', timestamp)