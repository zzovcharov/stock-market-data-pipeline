SELECT symbol, timestamp, open, high, low, close, volume
FROM {{source('raw', 'bars')}}