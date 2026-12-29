from pathlib import Path

import duckdb
from fastapi import FastAPI

app = FastAPI(title="Market data API")

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "warehouse.duckdb"


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/bars/{symbol}")
def daily_bars(symbol: str, limit: int = 5):
    con = duckdb.connect(str(DB_PATH), read_only=True)
    rows = con.execute(
        "SELECT symbol, trade_date, day_high, day_low, day_volume "
        "FROM daily_bars WHERE symbol = ? "
        "ORDER BY trade_date DESC LIMIT ?",
        [symbol.upper(), limit],
    ).fetchall()
    con.close()
    return [
        {"symbol": r[0], "trade_date": str(r[1]), "day_high": r[2],
         "day_low": r[3], "day_volume": r[4]}
        for r in rows
    ]

@app.get("/quotes/{symbol}/hourly")
def hourly_quotes(symbol: str, limit: int = 24):
    con = duckdb.connect(str(DB_PATH), read_only=True)
    rows = con.execute(
        "SELECT symbol, hour, avg_spread, avg_mid_price, quote_count "
        "FROM hourly_quotes WHERE symbol = ? "
        "ORDER BY hour DESC LIMIT ?",
        [symbol.upper(), limit],
    ).fetchall()
    con.close()
    return [
        {"symbol": r[0], "hour": str(r[1]), "avg_spread": round(r[2], 4),
         "avg_mid_price": round(r[3], 2), "quote_count": r[4]}
        for r in rows
    ]

@app.get("/symbols")
def symbols():
    con = duckdb.connect(str(DB_PATH), read_only=True)
    quotes = con.execute("SELECT DISTINCT symbol FROM hourly_quotes ORDER BY 1").fetchall()
    bars = con.execute("SELECT DISTINCT symbol FROM daily_bars ORDER BY 1").fetchall()
    con.close()
    return {"quotes": [r[0] for r in quotes], "bars": [r[0] for r in bars]}