import duckdb
from pathlib import Path

root = Path(__file__).resolve().parent.parent
bars_glob = (root / "data" / "raw" / "bars_*.jsonl").as_posix()

con = duckdb.connect(str(root / "data" / "warehouse.duckdb"))

con.execute(
    f"""
    CREATE OR REPLACE TABLE bars AS
    SELECT DISTINCT *
    FROM read_json_auto('{bars_glob}')
    """
)
print(
    con.execute(
        "SELECT symbol, COUNT(*) AS rows_in_bars FROM bars GROUP BY symbol ORDER BY symbol"
    ).fetchall()
)