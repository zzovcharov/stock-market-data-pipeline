import duckdb
from pathlib import Path
root = Path(__file__).resolve().parent.parent

con = duckdb.connect(str(root / "data" / "warehouse.duckdb"))

con.sql(
    f"""
    CREATE OR REPLACE TABLE bars AS
    SELECT DISTINCT *
    FROM read_json_auto('{root / "data" / "raw" / "bars_AAPL.jsonl"}')
""")
print(con.sql("SELECT COUNT(*) AS rows_in_bars FROM bars"))


