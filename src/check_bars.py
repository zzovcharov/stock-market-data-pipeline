from pathlib import Path

import duckdb

bars_path = Path(__file__).resolve().parent.parent / "data" / "raw" / "bars_AAPL.jsonl"
con = duckdb.connect()
newest = con.execute(
    f"SELECT max(timestamp) FROM read_json_auto('{bars_path.as_posix()}')"
).fetchone()[0]
print("Newest bar:", newest)