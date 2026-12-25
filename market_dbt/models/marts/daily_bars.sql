SELECT symbol,
       CAST(timestamp AS DATE) AS trade_date,
       MAX(high) AS day_high,
       MIN(low) AS day_low,
       sum(volume) AS day_volume
FROM {{ ref('stg_bars')}}
GROUP BY symbol, CAST(timestamp AS DATE)