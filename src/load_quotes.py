from queue import PriorityQueue

import duckdb
from pathlib import Path

root = Path(__file__).resolve().parent.parent
con = duckdb.connect(str(root / "data" / "warehouse.duckdb"))

quotes_path = root / "data" / "raw" / "quotes_2026-12-16.jsonl"

con.execute(
    f"""
    CREATE OR REPLACE TABLE quotes AS 
    SELECT DISTINCT * 
    FROM read_json_auto('{quotes_path}')
    """
)

raw_count = con.sql(f"SELECT COUNT(*) AS raw_rows FROM read_json_auto('{quotes_path}')")
clean_count = con.sql("SELECT COUNT(*) AS clean_rows FROM quotes")
print(raw_count)
print(clean_count)


