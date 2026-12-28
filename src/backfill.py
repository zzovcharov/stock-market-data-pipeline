import duckdb
import json
from datetime import datetime, timezone
from pathlib import Path
import yfinance as yf
from src.gaps import find_gaps


ticker = "AAPL"
raw_dir = Path(__file__).resolve().parent.parent / "data" / "raw"
raw_dir.mkdir(parents=True, exist_ok=True)
bars_path = raw_dir / f"bars_{ticker}.jsonl"

def write_bars(bars):
    bars.columns = bars.columns.get_level_values(0)
    with open(bars_path, "a") as f:
        for timestamp, row in bars.iterrows():
            record = {
                "symbol": ticker,
                "timestamp": str(timestamp),
                "open": float(row["Open"]),
                "high": float(row["High"]),
                "low": float(row["Low"]),
                "close": float(row["Close"]),
                "volume": int(row["Volume"]),
            }
            f.write(json.dumps(record) + "\n")

def full_pull():
    bars = yf.download(ticker, period="5d", interval="1h")
    write_bars(bars)

def fetch_window(start, end):
    bars = yf.download(ticker, start=start, end=end, interval="1h")
    write_bars(bars)

if bars_path.exists():
    print("file exists, checking gaps")
    gaps = find_gaps()
    for timestamp, previous_ts, gap in gaps:
        fetch_window(previous_ts, timestamp)
    latest = duckdb.connect().execute(f"SELECT max(timestamp) FROM read_json_auto('{bars_path}')").fetchone()[0]
    fetch_window(latest, datetime.now(timezone.utc))

else:
    full_pull()
