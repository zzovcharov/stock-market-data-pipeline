import json
from pathlib import Path

import yfinance as yf

ticker = "AAPL"
raw_dir = Path(__file__).resolve().parent.parent / "data" / "raw"
raw_dir.mkdir(parents=True, exist_ok=True)

bars = yf.download(ticker, period="5d", interval="1h")
bars.columns = bars.columns.get_level_values(0)

with open(raw_dir / f"bars_{ticker}.jsonl", "a") as f:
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