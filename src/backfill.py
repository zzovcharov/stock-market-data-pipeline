import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import yfinance as yf

from src.config import SYMBOLS
from src.gaps import find_gaps

raw_dir = Path(__file__).resolve().parent.parent / "data" / "raw"
raw_dir.mkdir(parents=True, exist_ok=True)


def write_bars(bars, ticker, bars_path):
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


def full_pull(ticker, bars_path):
    bars = yf.download(ticker, period="5d", interval="1h")
    write_bars(bars, ticker, bars_path)


def fetch_window(ticker, bars_path, start, end):
    bars = yf.download(ticker, start=start, end=end, interval="1h")
    write_bars(bars, ticker, bars_path)


def backfill(ticker):
    bars_path = raw_dir / f"bars_{ticker}.jsonl"
    if bars_path.exists():
        print(f"{ticker}: file exists, checking gaps")
        for timestamp, previous_ts, gap in find_gaps(bars_path):
            fetch_window(ticker, bars_path, previous_ts, timestamp)
        latest = duckdb.connect().execute(
            f"SELECT max(timestamp) FROM read_json_auto('{bars_path.as_posix()}')"
        ).fetchone()[0]
        fetch_window(ticker, bars_path, latest, datetime.now(timezone.utc))
    else:
        print(f"{ticker}: no file yet, full pull")
        full_pull(ticker, bars_path)


if __name__ == "__main__":
    failed = []
    for symbol in SYMBOLS:
        try:
            backfill(symbol)
        except Exception as e:
            print(f"{symbol} failed: {e}")
            failed.append(symbol)
    if failed:
        raise SystemExit(f"Backfill failed for: {failed}")