SELECT symbol,
       bid_price,
       ask_price,
       timestamp
FROM {{ source('raw', 'quotes') }}