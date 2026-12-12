import duckdb

result = duckdb.sql(
    """
    SELECT COUNT(*) AS total_rows,
        COUNT(DISTINCT timestamp) AS distinct_ts
    FROM read_json_auto('data/raw/bars_AAPL.jsonl')
""")


result2 = duckdb.sql(
    """
    SELECT DISTINCT *
    FROM read_json_auto('data/raw/bars_AAPL.jsonl')"""
)
print(result)
print(result2)

con = duckdb.connect("data/warehouse.duckdb")
con.sql(
    """
    CREATE OR REPLACE TABLE bars AS
    SELECT DISTINCT *
    FROM read_json_auto('data/raw/bars_AAPL.jsonl')"""
)

print(con.sql("SELECT COUNT(*) AS rows_in_bars FROM bars"))