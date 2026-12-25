SELECT symbol,
       bid_price,
       ask_price,
       timestamp,
       ask_price - bid_price AS spread,
       (bid_price + ask_price) / 2 AS mid_price
FROM {{ ref('stg_quotes') }}