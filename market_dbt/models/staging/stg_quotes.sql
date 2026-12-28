SELECT symbol,
       bid_price,
       ask_price,
       CAST(timestamp AS TIMESTAMPTZ) AS timestamp
FROM {{ source('raw', 'quotes') }}