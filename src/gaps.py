import duckdb
from pathlib import Path

root = Path(__file__).resolve().parent.parent


def find_gaps(bars_path):
    con = duckdb.connect()
    return con.execute(
        f"""
        WITH bars AS (
            SELECT DISTINCT timestamp
            FROM read_json_auto('{bars_path.as_posix()}')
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


if __name__ == "__main__":
    from src.config import SYMBOLS

    for symbol in SYMBOLS:
        path = root / "data" / "raw" / f"bars_{symbol}.jsonl"
        if path.exists():
            print(symbol, find_gaps(path))