SELECT *
FROM {{ ref('quotes_enriched')}}
WHERE spread < 0