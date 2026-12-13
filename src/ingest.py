import os
from dotenv import load_dotenv
import json
from datetime import datetime
import time

load_dotenv()

api_key = os.getenv("ALPACA_API_KEY")
api_secret = os.getenv("ALPACA_SECRET_KEY")

from alpaca.data.live import StockDataStream
stream = StockDataStream(api_key, api_secret)

tickers = ['AAPL', 'MSFT']

async def on_quote(quote):
    path = f"data/raw/quotes_{datetime.now().date()}.jsonl"
    print(quote.symbol, quote.bid_price, quote.ask_price, quote.timestamp)
    record = {
        "symbol": quote.symbol,
        "bid_price": quote.bid_price,
        "ask_price": quote.ask_price,
        "timestamp": quote.timestamp,
    }
    with open(path, "a") as f:
        f.write(json.dumps(record) + "\n")
stream.subscribe_quotes(on_quote, *tickers)

if __name__ == "__main__":
    while True:
        try:
            stream.run()
        except Exception as e:
            print(f"Connection lost: {e}")
            time.sleep(5)

