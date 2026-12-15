import duckdb
from pathlib import Path

root = Path(__file__).resolve().parent.parent
con = duckdb.connect()



def find_gaps():
    gaps = con.sql(
        f"""
        WITH bars AS (
            SELECT DISTINCT timestamp
            FROM read_json_auto('{root / "data" / "raw" / "bars_AAPL.jsonl"}')
        ),
        diffs AS (
            SELECT timestamp,
                   LAG(timestamp) OVER (ORDER BY timestamp) AS previous_ts,
                   timestamp - LAG(timestamp) OVER (ORDER BY timestamp) AS gap
            FROM bars
        )
        SELECT * FROM diffs
        WHERE gap > INTERVAL '1 hour' AND gap < INTERVAL '12 hours'
        ORDER BY timestamp
        """
    ).fetchall()
    return gaps

if __name__ == "__main__":
    for row in find_gaps():
        print(row)

